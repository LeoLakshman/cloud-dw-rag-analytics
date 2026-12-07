"""Unit tests for RAG metadata indexing, citation retrieval, and DuckDB SQL validation."""

from __future__ import annotations

from pathlib import Path

from ingestion.cloud_loader import CloudIngestionPipeline
from rag_assistant.indexer import MetadataIndexer
from rag_assistant.retriever import MetadataRAGAssistant
from warehouse.transform_elt import ELTWarehouseRunner


def _build_temp_warehouse(tmp_path: Path) -> Path:
    raw_dir = tmp_path / "raw"
    s3_dir = tmp_path / "s3"
    adls_dir = tmp_path / "adls"
    db_path = tmp_path / "wh" / "pharma_dw.duckdb"
    bi_dir = tmp_path / "bi"

    CloudIngestionPipeline(
        raw_dir=raw_dir, local_mode=True, local_s3_dir=s3_dir, local_adls_dir=adls_dir
    ).run(regenerate_raw=True, num_orders=40)
    ELTWarehouseRunner(
        landing_dir=s3_dir / "raw" / "pharma_commercial",
        fallback_raw_dir=raw_dir,
        db_path=db_path,
        bi_export_dir=bi_dir,
    ).run()
    return db_path


def test_rag_metadata_retrieval_accuracy_and_sql_validation(tmp_path: Path):
    db_path = _build_temp_warehouse(tmp_path)
    index_dir = tmp_path / "rag_index"

    indexer = MetadataIndexer(
        ddl_path="warehouse/snowflake_ddl.sql",
        dictionary_path="docs/data_dictionary.yaml",
        elt_path="warehouse/transform_elt.py",
        index_dir=index_dir,
        backend="tfidf",
    )
    meta = indexer.build_index()
    assert meta["chunk_count"] >= 15

    assistant = MetadataRAGAssistant(index_dir=index_dir, indexer=indexer)

    # 1. Core business + ELT rule query
    q1 = "Which table tracks net order revenue and how are duplicate billing rows filtered?"
    res1 = assistant.answer_and_generate_sql(q1, db_path=db_path, top_k=5)
    retrieved_ids_1 = [c["chunk_id"] for c in res1["citations"]]
    assert any("fact_commercial_orders" in cid or "billing" in cid for cid in retrieved_ids_1)
    assert all(c["score"] > 0 for c in res1["citations"])
    assert res1["validation"]["validated"] is True
    assert len(res1["validation"]["rows"]) >= 1

    # 2. SCD Type 2 query
    q2 = "How is SCD Type 2 tracked on dim_customer?"
    res2 = assistant.answer_and_generate_sql(q2, db_path=db_path, top_k=4)
    retrieved_ids_2 = [c["chunk_id"] for c in res2["citations"]]
    assert any("dim_customer" in cid or "scd_type_2" in cid for cid in retrieved_ids_2)
    assert res2["validation"]["validated"] is True

    # 3. DQ quarantine query
    q3 = "Which records were quarantined in audit_dq_rejections?"
    res3 = assistant.answer_and_generate_sql(q3, db_path=db_path, top_k=4)
    assert res3["validation"]["validated"] is True
    assert len(res3["validation"]["rows"]) >= 1

    # 4. OTIF carrier query
    q4 = "Show carrier OTIF shipment rate and average lead time"
    res4 = assistant.answer_and_generate_sql(q4, db_path=db_path, top_k=4)
    assert res4["validation"]["validated"] is True
    assert len(res4["validation"]["rows"]) >= 1

    # 5. Guardrail against destructive SQL
    bad_sql = assistant.validate_and_execute_sql("DROP TABLE analytics_dw.fact_commercial_orders;", db_path)
    assert bad_sql["validated"] is False
    assert "read-only" in bad_sql["error"].lower()
