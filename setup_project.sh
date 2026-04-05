#!/bin/bash
# setup_project.sh
# Run this ONCE to create the full GDPR pipeline folder structure.
# Usage: bash setup_project.sh
# Then copy your final.csv into the data/ folder.

set -e  # exit on any error

PROJECT="gdpr_pipeline"

echo ""
echo "=========================================="
echo "  GDPR Pipeline — Project Setup"
echo "=========================================="
echo ""

# ── 1. Create root folder ─────────────────────────────────────────────────────
mkdir -p "$PROJECT"
cd "$PROJECT"
echo "✅ Created project root: $PROJECT/"

# ── 2. Create all folders ─────────────────────────────────────────────────────
mkdir -p data                                      # put final.csv here
mkdir -p output/chroma_db                          # ChromaDB writes here
mkdir -p scripts                                   # Python pipeline scripts
mkdir -p fastapi_app                               # FastAPI app
mkdir -p dags                                      # Airflow DAGs
mkdir -p dbt_gdpr/models/staging                   # dbt staging layer
mkdir -p dbt_gdpr/models/marts                     # dbt mart layer
mkdir -p dbt_gdpr/tests                            # dbt data tests
mkdir -p dbt_gdpr/macros                           # dbt macros (optional)
mkdir -p logs                                      # Airflow logs

echo "✅ Created all directories"

# ── 3. Create placeholder files so folders are tracked by git ─────────────────
touch data/.gitkeep
touch output/.gitkeep
touch logs/.gitkeep

# ── 4. Create .gitignore ──────────────────────────────────────────────────────
cat > .gitignore << 'EOF'
# Data & output
data/final.csv
output/
logs/

# Python
venv/
__pycache__/
*.pyc
*.pyo
.env

# dbt
dbt_gdpr/target/
dbt_gdpr/dbt_packages/

# Docker
.docker/

# OS
.DS_Store
Thumbs.db
EOF

echo "✅ Created .gitignore"

# ── 5. Print final structure ──────────────────────────────────────────────────
echo ""
echo "=========================================="
echo "  Folder Structure Created"
echo "=========================================="
echo ""
find . -not -path '*/\.*' | sort | sed 's|[^/]*/|   |g'

echo ""
echo "=========================================="
echo "  NEXT STEPS"
echo "=========================================="
echo ""
echo "  1. Copy your CSV:"
echo "     cp /path/to/final.csv $PROJECT/data/final.csv"
echo ""
echo "  2. Copy all pipeline files into their folders:"
echo "     - Dockerfile              → $PROJECT/"
echo "     - Dockerfile.fastapi      → $PROJECT/"
echo "     - docker-compose.yml      → $PROJECT/"
echo "     - requirements.txt        → $PROJECT/"
echo "     - .env                    → $PROJECT/"
echo "     - scripts/init_db.py                  → $PROJECT/scripts/"
echo "     - scripts/kafka_producer_minibatch.py → $PROJECT/scripts/"
echo "     - scripts/kafka_consumer_spark.py     → $PROJECT/scripts/"
echo "     - fastapi_app/main.py                 → $PROJECT/fastapi_app/"
echo "     - dags/gdpr_dag.py                    → $PROJECT/dags/"
echo "     - dbt_gdpr/dbt_project.yml            → $PROJECT/dbt_gdpr/"
echo "     - dbt_gdpr/profiles.yml               → $PROJECT/dbt_gdpr/"
echo "     - dbt_gdpr/models/staging/stg_gdpr_cases.sql    → $PROJECT/dbt_gdpr/models/staging/"
echo "     - dbt_gdpr/models/marts/fines_by_country.sql    → $PROJECT/dbt_gdpr/models/marts/"
echo "     - dbt_gdpr/models/marts/violations_by_article.sql → $PROJECT/dbt_gdpr/models/marts/"
echo "     - dbt_gdpr/models/marts/top_companies_by_fine.sql → $PROJECT/dbt_gdpr/models/marts/"
echo "     - dbt_gdpr/models/marts/monthly_trends.sql      → $PROJECT/dbt_gdpr/models/marts/"
echo ""
echo "  3. Create Python environment:"
echo "     cd $PROJECT"
echo "     python3.10 -m venv venv"
echo "     source venv/bin/activate"
echo "     pip install pysqlite3-binary==0.5.2"
echo "     pip install -r requirements.txt"
echo ""
echo "  4. Start Docker services:"
echo "     docker-compose up -d"
echo ""
echo "  5. Initialise Postgres:"
echo "     python scripts/init_db.py"
echo ""
echo "  6. Verify dbt connection:"
echo "     cd dbt_gdpr && dbt debug && cd .."
echo ""
echo "  7. Trigger the pipeline (Airflow UI at http://localhost:8080):"
echo "     Username: airflow | Password: airflow"
echo "     Or run manually:"
echo "     python scripts/kafka_producer_minibatch.py &"
echo "     python scripts/kafka_consumer_spark.py"
echo "     cd dbt_gdpr && dbt run && cd .."
echo "     uvicorn fastapi_app.main:app --reload --port 8000"
echo ""
echo "=========================================="
echo "  Done! Project structure is ready."
echo "=========================================="
