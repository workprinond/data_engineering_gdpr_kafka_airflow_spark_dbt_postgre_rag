"""
kafka_producer_minibatch.py
Reads final.csv and streams rows to Kafka in mini-batches.
Columns streamed: Country, Decision Date, Fine, Decision, Company,
                  Quoted Article, Terms
Usage:
    python scripts/kafka_producer_minibatch.py
"""

import csv
import json
import logging
import os
import time
from typing import Generator
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s %(message)s"
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC           = os.getenv("KAFKA_TOPIC", "gdpr-cases")
CSV_PATH        = os.getenv("CSV_PATH", "./data/final.csv")
BATCH_SIZE      = int(os.getenv("BATCH_SIZE", 50))
BATCH_DELAY_S   = 0.05     # small pause between batches to avoid overwhelming consumer
LINGER_MS       = 20       # Kafka network batching window
# ──────────────────────────────────────────────────────────────────────────────


def clean_row(row: dict, index: int) -> dict:
    """Normalise column names and types from the raw CSV row."""
    raw_fine = row.get("Fine", "0").strip().replace(",", "").replace("€", "") or "0"
    try:
        fine = float(raw_fine)
    except ValueError:
        fine = 0.0

    return {
        "case_id":       f"GDPR-{index:05d}",
        "country":       row.get("Country", "").strip().lower(),
        "decision_date": row.get("Decision Date", "").strip(),
        "fine_amount":   fine,
        "decision":      row.get("Decision", "").strip(),
        "company":       row.get("Company", "").strip(),
        "quoted_article": row.get("Quoted Article", "").strip(),
        "terms":         row.get("Terms", "").strip(),
    }


def chunked(iterable, size: int) -> Generator:
    chunk = []
    for item in iterable:
        chunk.append(item)
        if len(chunk) == size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def on_error(exc: KafkaError) -> None:
    log.error("Delivery failed: %s", exc)


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",               # wait for all replicas
        retries=5,
        linger_ms=LINGER_MS,
        compression_type="gzip",  # compress repeated JSON keys
        batch_size=32_768,        # 32 KB network batch
    )


def stream(producer: KafkaProducer) -> None:
    total = 0

    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)

        for batch_num, batch in enumerate(chunked(reader, BATCH_SIZE), start=1):
            futures = []

            for i, raw_row in enumerate(batch):
                record = clean_row(raw_row, total + i)
                key    = f"{record['country']}-{record['case_id']}"

                future = producer.send(
                    TOPIC,
                    key=key,
                    value=record,
                    headers=[("batch_num", str(batch_num).encode())]
                )
                future.add_errback(on_error)
                futures.append(future)

            # Wait for full batch acknowledgement before moving on
            for f in futures:
                f.get(timeout=30)

            total += len(batch)
            log.info(
                "Batch %03d → %d rows | %d total sent",
                batch_num, len(batch), total
            )
            time.sleep(BATCH_DELAY_S)

    producer.flush()
    log.info("✅ Streaming complete — %d rows sent to topic '%s'", total, TOPIC)


if __name__ == "__main__":
    log.info("Connecting to Kafka at %s …", KAFKA_BOOTSTRAP)
    producer = make_producer()
    try:
        stream(producer)
    finally:
        producer.close()
        log.info("Producer closed.")
