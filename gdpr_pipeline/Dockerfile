# Dockerfile — Custom Airflow 2.7.0 with Spark + ChromaDB support
FROM apache/airflow:2.7.0-python3.10

USER root

# ── Java (required by PySpark) ────────────────────────────────────────────────
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jdk \
        curl \
        build-essential && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ── Working directories ───────────────────────────────────────────────────────
RUN mkdir -p /opt/airflow/data /opt/airflow/output /opt/airflow/scripts && \
    chown -R airflow: /opt/airflow/data /opt/airflow/output /opt/airflow/scripts

USER airflow

# ── Python dependencies (order matters for ChromaDB) ─────────────────────────
# Step 1: pysqlite3 MUST be installed before chromadb
RUN pip install --no-cache-dir pysqlite3-binary==0.5.2

# Step 2: remaining packages
RUN pip install --no-cache-dir \
    python-dotenv==1.0.0 \
    pandas==2.0.3 \
    numpy==1.24.4 \
    kafka-python==2.0.2 \
    pyspark==3.4.1 \
    psycopg2-binary==2.9.7 \
    "SQLAlchemy==1.4.49" \
    dbt-core==1.6.6 \
    dbt-postgres==1.6.6 \
    chromadb==0.4.15 \
    "tokenizers==0.14.1" \
    "huggingface-hub==0.17.3" \
    "transformers==4.34.0" \
    "sentence-transformers==2.2.2" \
    "onnxruntime==1.16.3" \
    fastapi==0.103.2 \
    "uvicorn==0.23.2" \
    httpx==0.25.0
