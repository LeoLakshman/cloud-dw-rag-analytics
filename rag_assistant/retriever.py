"""RAG retriever and schema-grounded DuckDB/Snowflake SQL assistant."""

from __future__ import annotations

import json
import os
import pickle
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
from sklearn.metrics.pairwise import cosine_similarity

from rag_assistant.indexer import DocumentChunk, MetadataIndexer


@dataclass
class RetrievalResult:
    """Retrieved metadata chunk paired with its cosine similarity score."""

    chunk: DocumentChunk
    score: float


class MetadataRAGAssistant:
    """Retrieves schema/KPI citations and synthesizes DuckDB-validated SQL queries."""

    def __init__(
        self,
        index_dir: str | Path = "data/rag_index",
        indexer: MetadataIndexer | None = None,
    ) -> None:
        self.index_dir = Path(index_dir)
        self.indexer = indexer or MetadataIndexer(index_dir=self.index_dir)
        self._chunks: list[DocumentChunk] = []
        self._backend: str = "tfidf"
        self._vectorizer: Any = None
        self._matrix: Any = None
        self._embeddings: np.ndarray | None = None
        self._ensure_loaded()

    def _ensure_loaded(self) -> None:
        chunks_file = self.index_dir / "chunks.json"
        meta_file = self.index_dir / "index_meta.json"
        if not chunks_file.exists() or not meta_file.exists():
            self.indexer.build_index()

        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        self._backend = meta["backend"]
        raw_chunks = json.loads(chunks_file.read_text(encoding="utf-8"))
        self._chunks = [DocumentChunk.from_dict(item) for item in raw_chunks]

        if self._backend == "sentence-transformers" and (self.index_dir / "embeddings.npy").exists():
            self._embeddings = np.load(self.index_dir / "embeddings.npy")
        else:
            with (self.index_dir / "tfidf_vectorizer.pkl").open("rb") as handle:
                payload = pickle.load(handle)
            self._vectorizer = payload["vectorizer"]
            self._matrix = payload["matrix"]
            self._backend = "tfidf"

    def rebuild_index(self) -> dict[str, Any]:
        """Force re-indexing of DDL, data dictionary, and ELT rules."""
        meta = self.indexer.build_index()
        self._ensure_loaded()
        return meta

    def retrieve(self, query: str, top_k: int = 4) -> list[RetrievalResult]:
        """Return the top-k most relevant metadata chunks with cosine similarity scores."""
        if not query.strip():
            return []

        if self._backend == "sentence-transformers" and self._embeddings is not None:
            from sentence_transformers import SentenceTransformer

            model = SentenceTransformer("all-MiniLM-L6-v2")
            q_vec = model.encode([query], normalize_embeddings=True)
            sims = cosine_similarity(q_vec, self._embeddings)[0]
        else:
            q_vec = self._vectorizer.transform([query])
            sims = cosine_similarity(q_vec, self._matrix)[0]

        ranked_idx = np.argsort(sims)[::-1][:top_k]
        return [
            RetrievalResult(chunk=self._chunks[int(idx)], score=round(float(sims[int(idx)]), 4))
            for idx in ranked_idx
        ]

    @staticmethod
    def _synthesize_local_sql(query: str) -> tuple[str, str]:
        """Generate grounded SQL and explanation from query intent + warehouse schema."""
        q = query.lower()

        if any(tok in q for tok in ["duplicate", "billing", "dedup", "qualify", "edi"]):
            sql = """SELECT
    f.billing_status,
    COUNT(*) AS order_count,
    ROUND(SUM(f.gross_amount), 2) AS total_gross_amount,
    ROUND(SUM(f.rebate_discount), 2) AS total_rebate_discount,
    ROUND(SUM(f.net_order_revenue), 2) AS total_net_order_revenue
FROM analytics_dw.fact_commercial_orders f
GROUP BY f.billing_status
ORDER BY total_net_order_revenue DESC;"""
            explanation = (
                "`analytics_dw.fact_commercial_orders` tracks `net_order_revenue` "
                "(`gross_amount - COALESCE(rebate_discount, 0)`). Duplicate billing rows in "
                "`raw_billing` are filtered in `staging.stg_billing` via "
                "`QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(order_id) "
                "ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC, TRIM(billing_id) DESC) = 1`."
            )
            return explanation, sql

        if any(tok in q for tok in ["quarantine", "reject", "dq", "null", "quality", "audit"]):
            sql = """SELECT
    source_table,
    rejection_reason,
    COUNT(*) AS rejected_rows
FROM audit.audit_dq_rejections
GROUP BY source_table, rejection_reason
ORDER BY rejected_rows DESC;"""
            explanation = (
                "Rows with null/blank business keys (`customer_id`, `product_id`, `ndc_code`, "
                "`order_id`, `billing_id`, `shipment_id`) or non-positive quantities/negative amounts "
                "are quarantined in `audit.audit_dq_rejections` and reconciled in `audit.audit_elt_runs`."
            )
            return explanation, sql

        if any(tok in q for tok in ["otif", "on-time", "on time", "carrier", "shipment", "lead time"]):
            sql = """SELECT
    f.carrier,
    COUNT(*) AS total_shipments,
    ROUND(SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS otif_rate_pct,
    ROUND(AVG(f.lead_time_days), 2) AS avg_lead_time_days
FROM analytics_dw.fact_commercial_orders f
WHERE f.carrier IS NOT NULL
GROUP BY f.carrier
ORDER BY otif_rate_pct DESC;"""
            explanation = (
                "Cold-chain shipment performance is tracked in `analytics_dw.fact_commercial_orders` "
                "via `carrier`, `lead_time_days`, and `is_on_time` (comparing delivery lead time against `promised_days`)."
            )
            return explanation, sql

        if any(tok in q for tok in ["scd", "history", "version", "effective_from", "customer", "segment"]):
            sql = """SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    c.region,
    c.effective_from,
    c.effective_to,
    c.is_current
FROM analytics_dw.dim_customer c
ORDER BY c.customer_id, c.effective_from;"""
            explanation = (
                "`analytics_dw.dim_customer` and `analytics_dw.dim_product` use SCD Type 2 tracking "
                "with `effective_from`, `effective_to` (via `LEAD(updated_at)`), `is_current`, and `record_hash`."
            )
            return explanation, sql

        if any(tok in q for tok in ["therapeutic", "product", "gtn", "rebate", "discount", "revenue"]):
            sql = """SELECT
    p.therapeutic_area,
    COUNT(DISTINCT f.order_id) AS order_count,
    ROUND(SUM(f.gross_amount), 2) AS gross_revenue,
    ROUND(SUM(f.rebate_discount), 2) AS total_rebates,
    ROUND(SUM(f.net_order_revenue), 2) AS net_order_revenue,
    ROUND(SUM(f.rebate_discount) * 100.0 / NULLIF(SUM(f.gross_amount), 0), 2) AS gtn_discount_pct
FROM analytics_dw.fact_commercial_orders f
JOIN analytics_dw.dim_product p ON f.product_sk = p.product_sk
GROUP BY p.therapeutic_area
ORDER BY net_order_revenue DESC;"""
            explanation = (
                "`analytics_dw.fact_commercial_orders` joined with `analytics_dw.dim_product` "
                "breaks down Net Order Revenue and Gross-to-Net (GTN) rebate erosion across therapeutic areas."
            )
            return explanation, sql

        # Default star-schema KPI summary query
        sql = """SELECT
    d.fiscal_quarter,
    c.region,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.net_order_revenue), 2) AS net_order_revenue,
    ROUND(SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS otif_rate_pct
FROM analytics_dw.fact_commercial_orders f
JOIN analytics_dw.dim_date d ON f.order_date_key = d.date_key
JOIN analytics_dw.dim_customer c ON f.customer_sk = c.customer_sk
GROUP BY d.fiscal_quarter, c.region
ORDER BY d.fiscal_quarter, net_order_revenue DESC;"""
        explanation = (
            "Querying the star schema (`fact_commercial_orders` joined to `dim_date` and `dim_customer`) "
            "provides fiscal-quarter Net Order Revenue and On-Time In-Full (OTIF) metrics by region."
        )
        return explanation, sql

    def _try_llm_synthesis(self, query: str, citations: list[RetrievalResult]) -> tuple[str, str] | None:
        context = "\n\n".join(
            f"[{res.chunk.section} | score={res.score}]\n{res.chunk.content}" for res in citations
        )
        prompt = (
            "You are a Snowflake & DuckDB Data Warehouse SQL assistant. "
            "Using ONLY the retrieved schema context below, answer the user's question concisely "
            "and return one valid DuckDB/Snowflake SELECT SQL query inside a ```sql``` block.\n\n"
            f"Context:\n{context}\n\nQuestion: {query}"
        )

        gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
        if gemini_key:
            try:
                from google import genai

                client = genai.Client(api_key=gemini_key)
                resp = client.models.generate_content(model="gemini-2.5-flash", contents=prompt)
                text = resp.text or ""
                sql_match = re.search(r"```sql\s*([\s\S]*?)```", text, re.IGNORECASE)
                if sql_match:
                    return text, sql_match.group(1).strip()
            except Exception:  # noqa: BLE001
                pass

        openai_key = os.getenv("OPENAI_API_KEY", "").strip()
        if openai_key:
            try:
                from openai import OpenAI

                client = OpenAI(api_key=openai_key)
                resp = client.chat.completions.create(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": prompt}],
                )
                text = resp.choices[0].message.content or ""
                sql_match = re.search(r"```sql\s*([\s\S]*?)```", text, re.IGNORECASE)
                if sql_match:
                    return text, sql_match.group(1).strip()
            except Exception:  # noqa: BLE001
                pass

        return None

    @staticmethod
    def validate_and_execute_sql(
        sql: str,
        db_path: str | Path,
        *,
        execute: bool = True,
        limit: int = 25,
    ) -> dict[str, Any]:
        """Validate SQL against DuckDB with EXPLAIN and optionally execute read-only preview."""
        db_file = Path(db_path)
        if not db_file.exists():
            return {"validated": False, "error": f"Warehouse database not found at {db_file}", "rows": []}

        # Guard against destructive statements in interactive assistant
        stripped = sql.strip().rstrip(";")
        if not re.match(r"^(SELECT|WITH)\b", stripped, re.IGNORECASE):
            return {"validated": False, "error": "Only read-only SELECT/WITH queries are allowed.", "rows": []}

        conn = duckdb.connect(str(db_file), read_only=True)
        try:
            conn.execute(f"EXPLAIN {stripped}")
            if not execute:
                return {"validated": True, "error": None, "columns": [], "rows": []}

            rel = conn.execute(f"SELECT * FROM ({stripped}) AS _rag_q LIMIT {int(limit)}")
            columns = [desc[0] for desc in rel.description]
            rows = [dict(zip(columns, row)) for row in rel.fetchall()]
            return {"validated": True, "error": None, "columns": columns, "rows": rows}
        except duckdb.Error as exc:
            return {"validated": False, "error": str(exc), "columns": [], "rows": []}
        finally:
            conn.close()

    def answer_and_generate_sql(
        self,
        query: str,
        *,
        db_path: str | Path | None = "data/warehouse/pharma_dw.duckdb",
        top_k: int = 4,
        execute_sql: bool = True,
    ) -> dict[str, Any]:
        """Retrieve metadata citations, generate SQL, and validate/execute against DuckDB."""
        citations = self.retrieve(query, top_k=top_k)
        llm_output = self._try_llm_synthesis(query, citations)
        if llm_output is not None:
            explanation, sql = llm_output
            generator_mode = "llm"
        else:
            explanation, sql = self._synthesize_local_sql(query)
            generator_mode = "local-schema-grounded"

        validation = (
            self.validate_and_execute_sql(sql, db_path, execute=execute_sql)
            if db_path is not None
            else {"validated": False, "error": "No database path provided", "columns": [], "rows": []}
        )

        return {
            "query": query,
            "generator_mode": generator_mode,
            "explanation": explanation,
            "sql": sql,
            "validation": validation,
            "citations": [
                {
                    "chunk_id": res.chunk.chunk_id,
                    "source_file": res.chunk.source_file,
                    "section": res.chunk.section,
                    "chunk_type": res.chunk.chunk_type,
                    "score": res.score,
                    "content": res.chunk.content,
                }
                for res in citations
            ],
        }
