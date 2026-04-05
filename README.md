# GDPR Pipeline — End to End Setup Guide

## Architecture

```
final.csv
   ↓
Kafka Producer (mini-batch, 50 rows/batch)
   ↓
Kafka Topic: 'gdpr-cases'
   ↓
Kafka Consumer
   ↓
Spark ETL (raw clean + write)
   ├── Postgres → raw_gdpr_cases table
   └── ChromaDB → vectorized Decision + Terms
   ↓
dbt (SQL transformations)
   ├── fines_by_country
   ├── violations_by_article
   ├── top_companies_by_fine
   └── monthly_trends
   ↓
Postgres (clean dbt models)
   ↓
FastAPI
   ├── /stats/country
   ├── /stats/violations
   ├── /stats/companies
   ├── /stats/trends
   └── /search?q=...  (ChromaDB semantic search)
```

## Compatible Version Matrix

| Tool              | Version        | Notes                                      |
|-------------------|----------------|--------------------------------------------|
| Python            | 3.10.x         | Required by all libraries below            |
| Apache Kafka      | 3.5.0          | Via Confluent Docker image 7.5.0           |
| kafka-python      | 2.0.2          | Python Kafka client                        |
| Apache Spark      | 3.4.1          | Compatible with Python 3.10                |
| PySpark           | 3.4.1          | Must match Spark version exactly           |
| PostgreSQL        | 15             | Via Docker                                 |
| psycopg2-binary   | 2.9.7          | Postgres Python driver                     |
| SQLAlchemy        | 1.4.49         | dbt and FastAPI both need <2.0             |
| dbt-postgres      | 1.6.6          | dbt core 1.6.x                            |
| ChromaDB          | 0.4.15         | Stable release with pysqlite3              |
| pysqlite3-binary  | 0.5.2          | Required by ChromaDB on Linux              |
| sentence-transformers | 2.2.2      | Embedding model                            |
| FastAPI           | 0.103.2        | REST API framework                         |
| uvicorn           | 0.23.2         | ASGI server for FastAPI                    |
| Apache Airflow    | 2.7.0          | Orchestration                              |
| pandas            | 2.0.3          | Data manipulation                          |
| numpy             | 1.24.4         | Required by sentence-transformers          |

## Project Structure

```
gdpr_pipeline/
├── README.md
├── .env                          # environment variables
├── docker-compose.yml            # Kafka, Zookeeper, Postgres, Airflow
├── Dockerfile                    # Custom Airflow image
├── requirements.txt              # All Python dependencies
├── data/
│   └── final.csv                 # Your GDPR dataset (copy here)
├── scripts/
│   ├── kafka_producer_minibatch.py
│   ├── kafka_consumer_spark.py
│   └── init_db.py                # Creates Postgres tables
├── dbt_gdpr/                     # dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       │   └── stg_gdpr_cases.sql
│       └── marts/
│           ├── fines_by_country.sql
│           ├── violations_by_article.sql
│           ├── top_companies_by_fine.sql
│           └── monthly_trends.sql
├── fastapi_app/
│   └── main.py
└── dags/
    └── gdpr_dag.py
```

## Step-by-Step Installation

### Step 1 — Prerequisites

```bash
# macOS
brew install python@3.10 docker docker-compose

# Ubuntu/Debian
sudo apt-get update
sudo apt-get install -y python3.10 python3.10-venv python3-pip docker.io docker-compose
```

### Step 2 — Clone / Create Project

```bash
mkdir gdpr_pipeline && cd gdpr_pipeline
# Copy your final.csv into data/
mkdir -p data scripts dbt_gdpr/models/staging dbt_gdpr/models/marts fastapi_app dags
cp /path/to/final.csv data/
```

### Step 3 — Python Virtual Environment

```bash
python3.10 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install --upgrade pip
pip install -r requirements.txt
```

### Step 4 — Start Docker Services

```bash
docker-compose up -d
# Wait ~60 seconds for all services to be healthy
docker-compose ps    # all should show 'healthy' or 'running'
```

### Step 5 — Initialise Postgres Tables

```bash
python scripts/init_db.py
```

### Step 6 — Set up dbt

```bash
cd dbt_gdpr
dbt debug      # confirm connection to Postgres
dbt deps       # install any packages
cd ..
```

### Step 7 — Run the Pipeline Manually (without Airflow)

```bash
# Terminal 1 — start consumer (waits for messages)
python scripts/kafka_consumer_spark.py

# Terminal 2 — start producer (streams final.csv)
python scripts/kafka_producer_minibatch.py

# After consumer finishes, run dbt transformations
cd dbt_gdpr && dbt run && cd ..

# Start FastAPI
uvicorn fastapi_app.main:app --reload --port 8000
```

### Step 8 — Run via Airflow

```bash
# Airflow UI at http://localhost:8080
# username: airflow, password: airflow
# Trigger DAG: gdpr_etl_pipeline
```

## API Endpoints (once FastAPI is running)

```
GET  http://localhost:8000/                          # health check
GET  http://localhost:8000/stats/country             # fines by country
GET  http://localhost:8000/stats/violations          # violations by article
GET  http://localhost:8000/stats/companies           # top companies by fine
GET  http://localhost:8000/stats/trends              # monthly trends
GET  http://localhost:8000/search?q=data+minimization # semantic search
GET  http://localhost:8000/docs                      # Swagger UI
```
