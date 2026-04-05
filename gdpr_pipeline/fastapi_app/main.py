"""
fastapi_app/main.py
GDPR Pipeline REST API
Serves pre-aggregated dbt models from Postgres and semantic search from ChromaDB.

Endpoints:
  GET /                        health check
  GET /stats/country           fines_by_country dbt model
  GET /stats/violations        violations_by_article dbt model
  GET /stats/companies         top_companies_by_fine dbt model
  GET /stats/trends            monthly_trends dbt model
  GET /search?q=...            ChromaDB semantic search
  GET /docs                    Swagger UI (auto-generated)
"""

# ── ChromaDB sqlite3 fix — MUST be first ─────────────────────────────────────
__import__("pysqlite3")
import sys
sys.modules["sqlite3"] = sys.modules.pop("pysqlite3")
# ──────────────────────────────────────────────────────────────────────────────

import os
from typing import List, Optional

import chromadb
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from sentence_transformers import SentenceTransformer
from sqlalchemy import create_engine, text

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://gdpr_user:gdpr_pass@localhost:5432/gdpr"
)
CHROMA_PATH  = os.getenv("CHROMA_PATH", "./output/chroma_db")
# ──────────────────────────────────────────────────────────────────────────────

app = FastAPI(
    title="GDPR Enforcement API",
    description=(
        "Query GDPR enforcement data: fines by country, violations by article, "
        "top companies, monthly trends, and semantic case search."
    ),
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ── DB engine (connection pool) ───────────────────────────────────────────────
engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_size=5)


def query_db(sql: str, params: dict = None) -> List[dict]:
    """Execute a SQL query and return rows as list of dicts."""
    with engine.connect() as conn:
        result = conn.execute(text(sql), params or {})
        cols = result.keys()
        return [dict(zip(cols, row)) for row in result.fetchall()]


# ── ChromaDB client (lazy init) ───────────────────────────────────────────────
# Uses pure torch sentence-transformers — no onnxruntime needed
_chroma_collection = None
_st_model = None


def get_st_model():
    """Lazy-load the sentence transformer model (torch backend)."""
    global _st_model
    if _st_model is None:
        _st_model = SentenceTransformer("all-MiniLM-L6-v2")
    return _st_model


class TorchEmbeddingFunction:
    """
    Custom embedding function using sentence-transformers with torch.
    Replaces chromadb's default ONNXMiniLM which requires onnxruntime.
    """
    def __call__(self, input: List[str]) -> List[List[float]]:
        model = get_st_model()
        embeddings = model.encode(input, convert_to_numpy=True)
        return embeddings.tolist()


def get_chroma():
    global _chroma_collection
    if _chroma_collection is None:
        if not os.path.exists(CHROMA_PATH):
            raise HTTPException(
                status_code=503,
                detail="ChromaDB not initialised yet. Run the consumer pipeline first."
            )
        client = chromadb.PersistentClient(path=CHROMA_PATH)
        ef = TorchEmbeddingFunction()
        _chroma_collection = client.get_collection(
            name="gdpr_cases",
            embedding_function=ef,
        )
    return _chroma_collection


# ── Routes ────────────────────────────────────────────────────────────────────

@app.get("/", tags=["Health"])
def health():
    return {"status": "ok", "service": "GDPR Enforcement API"}


@app.get("/stats/country", tags=["Statistics"])
def stats_country(
    limit: int = Query(default=50, ge=1, le=200,
                       description="Max number of countries to return"),
    min_fine: float = Query(default=0, ge=0,
                            description="Filter countries with total_fines >= this value"),
):
    """
    Returns total fines, case counts, and averages per country.
    Source: dbt model `fines_by_country`.
    """
    sql = """
        SELECT *
        FROM fines_by_country
        WHERE total_fines >= :min_fine
        ORDER BY total_fines DESC NULLS LAST
        LIMIT :limit
    """
    rows = query_db(sql, {"min_fine": min_fine, "limit": limit})
    return {"count": len(rows), "data": rows}


@app.get("/stats/violations", tags=["Statistics"])
def stats_violations(
    limit: int = Query(default=50, ge=1, le=200),
):
    """
    Returns case counts and total fines per GDPR article.
    Source: dbt model `violations_by_article`.
    """
    sql = """
        SELECT *
        FROM violations_by_article
        ORDER BY total_cases DESC
        LIMIT :limit
    """
    rows = query_db(sql, {"limit": limit})
    return {"count": len(rows), "data": rows}


@app.get("/stats/companies", tags=["Statistics"])
def stats_companies(
    limit: int = Query(default=50, ge=1, le=100),
    country: Optional[str] = Query(default=None,
                                   description="Filter by country (e.g. 'germany')"),
):
    """
    Returns top companies ranked by total GDPR fines.
    Source: dbt model `top_companies_by_fine`.
    """
    if country:
        sql = """
            SELECT * FROM top_companies_by_fine
            WHERE LOWER(country_list) LIKE :country_pattern
            ORDER BY rank_by_fine
            LIMIT :limit
        """
        rows = query_db(sql, {
            "country_pattern": f"%{country.lower()}%",
            "limit": limit
        })
    else:
        sql = "SELECT * FROM top_companies_by_fine ORDER BY rank_by_fine LIMIT :limit"
        rows = query_db(sql, {"limit": limit})

    return {"count": len(rows), "data": rows}


@app.get("/stats/trends", tags=["Statistics"])
def stats_trends(
    year: Optional[int] = Query(default=None,
                                description="Filter by year, e.g. 2022"),
):
    """
    Returns monthly GDPR enforcement trends with cumulative totals.
    Source: dbt model `monthly_trends`.
    """
    if year:
        sql = """
            SELECT * FROM monthly_trends
            WHERE year = :year
            ORDER BY year_month
        """
        rows = query_db(sql, {"year": year})
    else:
        sql = "SELECT * FROM monthly_trends ORDER BY year_month"
        rows = query_db(sql)

    return {"count": len(rows), "data": rows}


@app.get("/search", tags=["Semantic Search"])
def search(
    q: str = Query(..., min_length=3, description="Natural language search query"),
    n: int = Query(default=10, ge=1, le=50,
                   description="Number of results to return"),
    country: Optional[str] = Query(default=None,
                                   description="Filter results by country"),
    min_fine: Optional[float] = Query(default=None,
                                      description="Filter by minimum fine amount (€)"),
):
    """
    Semantic search over GDPR cases using ChromaDB.
    Example: /search?q=unlawful data processing consent&country=germany
    """
    collection = get_chroma()

    # Build optional ChromaDB where filters
    where = {}
    if country and min_fine is not None:
        where = {
            "$and": [
                {"country": {"$eq": country.lower()}},
                {"fine_amount": {"$gte": min_fine}},
            ]
        }
    elif country:
        where = {"country": {"$eq": country.lower()}}
    elif min_fine is not None:
        where = {"fine_amount": {"$gte": min_fine}}

    try:
        results = collection.query(
            query_texts=[q],
            n_results=n,
            where=where if where else None,
            include=["documents", "metadatas", "distances"],
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    hits = []
    for doc, meta, dist in zip(
        results["documents"][0],
        results["metadatas"][0],
        results["distances"][0],
    ):
        hits.append({
            "similarity_score": round(1 - dist, 4),   # cosine: 1=identical
            "text":             doc,
            "country":          meta.get("country"),
            "company":          meta.get("company"),
            "fine_amount":      meta.get("fine_amount"),
            "decision_date":    meta.get("decision_date"),
        })

    return {"query": q, "count": len(hits), "results": hits}