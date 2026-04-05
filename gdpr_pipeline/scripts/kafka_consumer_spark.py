"""
kafka_consumer_spark.py
Consumes messages from Kafka topic 'gdpr-cases', accumulates them,
then runs Spark ETL (→ Postgres) and ChromaDB vectorisation.

Flow:
  Kafka topic → collect all messages → Spark ETL → Postgres (raw)
                                                  → ChromaDB (vectors)

Usage:
    python scripts/kafka_consumer_spark.py
"""

# ── ChromaDB sqlite3 fix — MUST be first ─────────────────────────────────────
__import__("pysqlite3")
import sys
sys.modules["sqlite3"] = sys.modules.pop("pysqlite3")
# ──────────────────────────────────────────────────────────────────────────────

import json
import logging
import os
import shutil
import time
from typing import List, Dict

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(levelname)s %(message)s"
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC            = os.getenv("KAFKA_TOPIC", "gdpr-cases")
GROUP_ID         = os.getenv("KAFKA_GROUP_ID", "gdpr-consumer-group")
CHROMA_PATH      = os.getenv("CHROMA_PATH", "./output/chroma_db")

POSTGRES_HOST    = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT    = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB      = os.getenv("POSTGRES_DB", "gdpr")
POSTGRES_USER    = os.getenv("POSTGRES_USER", "gdpr_user")
POSTGRES_PASS    = os.getenv("POSTGRES_PASSWORD", "gdpr_pass")
JDBC_URL         = (
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

# How long to wait for new messages before assuming producer is done (seconds)
IDLE_TIMEOUT_S   = 15
# ──────────────────────────────────────────────────────────────────────────────


# ── Step 1: Consume all messages from Kafka ───────────────────────────────────

def consume_all() -> List[Dict]:
    """
    Poll Kafka until no new messages arrive for IDLE_TIMEOUT_S seconds.
    Returns a list of cleaned record dicts.
    """
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: b.decode("utf-8") if b else None,
        max_poll_records=200,
        consumer_timeout_ms=IDLE_TIMEOUT_S * 1000,
    )

    records = []
    log.info("Listening on topic '%s' (idle timeout: %ds) …", TOPIC, IDLE_TIMEOUT_S)

    for msg in consumer:
        records.append(msg.value)
        if len(records) % 500 == 0:
            log.info("  … consumed %d messages so far", len(records))

    consumer.close()
    log.info("✅ Consumed %d messages total", len(records))
    return records


# ── Step 2: Spark ETL → Postgres ─────────────────────────────────────────────

def run_spark_etl(records: List[Dict]) -> pd.DataFrame:
    """
    Uses PySpark to clean and write raw records to Postgres.
    Returns a Pandas DataFrame for the ChromaDB step.
    """
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import (
        col, to_date, regexp_replace, trim, lower,
        when, lit
    )
    from pyspark.sql.types import DoubleType

    log.info("Starting Spark ETL for %d records …", len(records))

    spark = (
        SparkSession.builder
        .appName("GDPR_ETL")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        # PostgreSQL JDBC driver — must be in the classpath
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.6.0"
        )
        .config("spark.sql.shuffle.partitions", "4")   # small dataset
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Create Spark DataFrame from consumed records
    df = spark.createDataFrame(records)

    # ── Cleaning transformations ──────────────────────────────────────────────
    df_clean = (
        df
        .withColumn("country",       lower(trim(col("country"))))
        .withColumn("company",       trim(col("company")))
        .withColumn("decision",      trim(col("decision")))
        .withColumn("terms",         trim(col("terms")))
        .withColumn("quoted_article", trim(col("quoted_article")))
        # Parse decision_date — handles M/D/YYYY and YYYY-MM-DD
        .withColumn(
            "decision_date",
            to_date(col("decision_date"), "M/d/yyyy")
        )
        # Ensure fine_amount is numeric
        .withColumn(
            "fine_amount",
            col("fine_amount").cast(DoubleType())
        )
        .withColumn(
            "fine_amount",
            when(col("fine_amount").isNull(), lit(0.0))
            .otherwise(col("fine_amount"))
        )
        # Drop any completely empty rows
        .dropna(subset=["country", "decision_date"])
    )

    # ── Write raw records to Postgres ─────────────────────────────────────────
    log.info("Writing %d rows to Postgres (raw_gdpr_cases) …",
             df_clean.count())

    (
        df_clean
        .write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "raw_gdpr_cases")
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASS)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )

    log.info("✅ Spark ETL complete — data written to Postgres")

    # Return Pandas df for ChromaDB (Spark can't write to ChromaDB directly)
    pdf = df_clean.toPandas()
    spark.stop()
    return pdf


# ── Step 3: ChromaDB Vectorisation ────────────────────────────────────────────

def run_chromadb(pdf: pd.DataFrame) -> None:
    """
    Vectorises the 'decision' + 'terms' text fields and stores in ChromaDB.
    """
    import chromadb
    from chromadb.utils import embedding_functions

    log.info("Vectorising %d records into ChromaDB …", len(pdf))

    # Fresh collection each run
    if os.path.exists(CHROMA_PATH):
        shutil.rmtree(CHROMA_PATH)

    client = chromadb.PersistentClient(path=CHROMA_PATH)

    ef = embedding_functions.SentenceTransformerEmbeddingFunction(
        model_name="all-MiniLM-L6-v2"
    )

    collection = client.create_collection(
        name="gdpr_cases",
        embedding_function=ef,
        metadata={"hnsw:space": "cosine"},
    )

    BATCH = 50
    ids_buf, docs_buf, meta_buf = [], [], []

    for idx, row in pdf.iterrows():
        # Combine decision + terms for richer embeddings
        text = (
            f"Country: {row.get('country', '')}. "
            f"Company: {row.get('company', '')}. "
            f"Decision: {row.get('decision', '')}. "
            f"Articles: {row.get('quoted_article', '')}. "
            f"Terms: {row.get('terms', '')}."
        )

        ids_buf.append(str(row.get("case_id", idx)))
        docs_buf.append(text)
        meta_buf.append({
            "country":    str(row.get("country", "")),
            "company":    str(row.get("company", "")),
            "fine_amount": float(row.get("fine_amount", 0) or 0),
            "decision_date": str(row.get("decision_date", "")),
        })

        if len(ids_buf) >= BATCH:
            collection.add(ids=ids_buf, documents=docs_buf, metadatas=meta_buf)
            log.info("  Vectorised %d / %d", idx + 1, len(pdf))
            ids_buf, docs_buf, meta_buf = [], [], []

    if ids_buf:
        collection.add(ids=ids_buf, documents=docs_buf, metadatas=meta_buf)

    log.info("✅ ChromaDB vectorisation complete — %d vectors stored",
             collection.count())


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Step 1 — consume
    records = consume_all()
    if not records:
        log.warning("No records consumed. Is the producer running?")
        sys.exit(0)

    # Step 2 — Spark ETL → Postgres
    pdf = run_spark_etl(records)

    # Step 3 — ChromaDB
    run_chromadb(pdf)

    log.info("🎉 Consumer pipeline complete.")
