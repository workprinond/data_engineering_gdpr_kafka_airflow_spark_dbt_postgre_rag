"""
init_db.py
Run once before starting the pipeline.
Creates the raw_gdpr_cases table in Postgres.

Usage:
    python scripts/init_db.py
"""

import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

DDL = """
CREATE TABLE IF NOT EXISTS raw_gdpr_cases (
    id                  SERIAL PRIMARY KEY,
    case_id             TEXT,
    country             TEXT,
    decision_date       DATE,
    fine_amount         NUMERIC(20, 2),
    decision            TEXT,
    company             TEXT,
    quoted_article      TEXT,
    terms               TEXT,
    ingested_at         TIMESTAMP DEFAULT NOW()
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_raw_country       ON raw_gdpr_cases(country);
CREATE INDEX IF NOT EXISTS idx_raw_decision_date ON raw_gdpr_cases(decision_date);
CREATE INDEX IF NOT EXISTS idx_raw_fine_amount   ON raw_gdpr_cases(fine_amount);
CREATE INDEX IF NOT EXISTS idx_raw_company       ON raw_gdpr_cases(company);
"""

def main():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB", "gdpr"),
        user=os.getenv("POSTGRES_USER", "gdpr_user"),
        password=os.getenv("POSTGRES_PASSWORD", "gdpr_pass"),
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(DDL)
    print("✅ raw_gdpr_cases table created (or already exists)")
    cur.close()
    conn.close()

if __name__ == "__main__":
    main()
