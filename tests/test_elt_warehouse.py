"""Unit tests for DuckDB ELT deduplication, DQ quarantine, SCD Type 2, FK integrity, and BI export."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd

from ingestion.cloud_loader import CloudIngestionPipeline
from warehouse.transform_elt import ELTWarehouseRunner


def test_elt_deduplication_reconciliation_scd2_and_fk_integrity(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    s3_dir = tmp_path / "s3"
    adls_dir = tmp_path / "adls"
    db_path = tmp_path / "wh" / "pharma_dw.duckdb"
    bi_dir = tmp_path / "bi"

    ingestion = CloudIngestionPipeline(
        raw_dir=raw_dir,
        local_mode=True,
        local_s3_dir=s3_dir,
        local_adls_dir=adls_dir,
    )
    ingestion.run(regenerate_raw=True, num_orders=60)

    runner = ELTWarehouseRunner(
        landing_dir=s3_dir / "raw" / "pharma_commercial",
        fallback_raw_dir=raw_dir,
        db_path=db_path,
        bi_export_dir=bi_dir,
    )
    summary = runner.run()

    assert summary["status"] == "SUCCESS"
    assert summary["fk_integrity"]["passed"] is True
    assert summary["fk_integrity"]["orphan_customer_sk"] == 0
    assert summary["fk_integrity"]["orphan_product_sk"] == 0
    assert summary["fk_integrity"]["orphan_order_date_key"] == 0

    # Verify schema drift detected on orders, billing, shipments
    assert "legacy_promo_flag" in summary["schema_drift_detected"]["orders"]
    assert "erp_batch_note" in summary["schema_drift_detected"]["billing"]
    assert "cold_chain_sensor_v2" in summary["schema_drift_detected"]["shipments"]

    # Verify row-count reconciliation holds across all 5 source tables
    for src, counts in summary["reconciliation"].items():
        assert counts["raw_count"] == counts["staged_count"] + counts["dq_rejected"] + counts["dedup_dropped"], src

    # Verify duplicate billing rows (6 every-10th orders) and 1 duplicate order were dropped
    assert summary["reconciliation"]["billing"]["dedup_dropped"] == 6
    assert summary["reconciliation"]["orders"]["dedup_dropped"] == 1
    assert summary["reconciliation"]["orders"]["dq_rejected"] == 3  # null order_id, null customer_id, negative qty
    assert summary["fact_orders_count"] == 60

    # Verify SCD Type 2 and revised billing inside DuckDB
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        cust_versions = conn.execute(
            "SELECT is_current FROM analytics_dw.dim_customer WHERE customer_id = 'CUST-001' ORDER BY effective_from;"
        ).fetchall()
        assert [row[0] for row in cust_versions] == [False, True]

        prod_versions = conn.execute(
            "SELECT unit_wac_price, is_current FROM analytics_dw.dim_product WHERE product_id = 'PROD-102' ORDER BY effective_from;"
        ).fetchall()
        assert len(prod_versions) == 2
        assert prod_versions[0][1] is False
        assert prod_versions[1][1] is True

        # Verify ORD-10010 retained the revised billing row (Settled) rather than duplicate counting
        ord_10_count = conn.execute(
            "SELECT COUNT(*), MAX(billing_status) FROM analytics_dw.fact_commercial_orders WHERE order_id = 'ORD-10010';"
        ).fetchone()
        assert ord_10_count[0] == 1
        assert ord_10_count[1] == "Settled"
    finally:
        conn.close()

    # Verify Tableau BI exports
    csv_path = Path(summary["bi_exports"]["csv_path"])
    tds_path = Path(summary["bi_exports"]["tds_path"])
    meta_path = Path(summary["bi_exports"]["metadata_path"])
    assert csv_path.exists()
    assert tds_path.exists()
    assert meta_path.exists()

    df = pd.read_csv(csv_path)
    assert len(df) == 60
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    assert meta["row_count"] == 60
