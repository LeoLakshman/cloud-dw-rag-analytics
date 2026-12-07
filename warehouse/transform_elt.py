"""DuckDB-backed ELT transformation, DQ validation, SCD Type 2 builder, and Tableau BI exporter.

Transformation & DQ Rules:
1. Schema Validation & Drift Detection:
   - Required canonical columns must exist for customers, products, orders, billing, shipments.
   - Extra drifted columns (e.g., `legacy_promo_flag`, `erp_batch_note`, `cold_chain_sensor_v2`)
     are logged as schema drift metadata while projecting canonical staging schemas.
2. Data Quality Quarantine (`audit.audit_dq_rejections`):
   - Null or blank business keys (`customer_id`, `product_id`, `ndc_code`, `order_id`, `billing_id`,
     `shipment_id`) are quarantined and excluded from staging.
   - Non-positive quantities (`quantity <= 0`) or negative gross amounts (`gross_amount < 0`)
     in `orders` are quarantined.
3. Deduplication (`QUALIFY ROW_NUMBER()`):
   - Duplicate billing rows (e.g., EDI 810 retransmissions) are filtered by partitioning on
     `order_id` and keeping only the latest record ordered by `updated_at DESC`.
   - Duplicate order and shipment rows are filtered by `order_id` ordered by `updated_at DESC`.
4. SCD Type 2 Dimensions (`dim_customer`, `dim_product`):
   - Track attribute changes across `updated_at` using `LEAD(updated_at)` for `effective_to`
     and `is_current` boolean flags plus SHA-256 `record_hash`.
5. Star-Schema Fact (`fact_commercial_orders`):
   - Computes `net_order_revenue = gross_amount - COALESCE(rebate_discount, 0)`.
   - Verifies row-count reconciliation and zero orphan foreign-key references.
"""

from __future__ import annotations

import argparse
import csv
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


CANONICAL_SCHEMAS: dict[str, list[str]] = {
    "customers": ["customer_id", "customer_name", "segment", "region", "dea_license_tier", "updated_at"],
    "products": [
        "product_id",
        "ndc_code",
        "product_name",
        "therapeutic_area",
        "dosage_form",
        "unit_wac_price",
        "updated_at",
    ],
    "orders": [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "quantity",
        "gross_amount",
        "source_system",
        "updated_at",
    ],
    "billing": [
        "billing_id",
        "order_id",
        "billing_date",
        "billed_amount",
        "rebate_discount",
        "billing_status",
        "updated_at",
    ],
    "shipments": [
        "shipment_id",
        "order_id",
        "ship_date",
        "delivery_date",
        "carrier",
        "shipment_status",
        "promised_days",
        "updated_at",
    ],
}


def _inspect_csv_schema(csv_path: Path, expected_cols: list[str]) -> dict[str, Any]:
    if not csv_path.exists():
        raise FileNotFoundError(f"Expected staged CSV not found: {csv_path}")

    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, [])

    missing = [col for col in expected_cols if col not in header]
    if missing:
        raise ValueError(f"Schema validation failed for {csv_path.name}: missing columns {missing}")

    drifted = [col for col in header if col not in expected_cols]
    return {"file": csv_path.name, "header": header, "drifted_columns": drifted}


def _write_tableau_tds(tds_path: Path, csv_filename: str) -> None:
    """Generate a Tableau Data Source (.tds) XML descriptor for the exported mart CSV."""
    tds_xml = f"""<?xml version='1.0' encoding='utf-8' ?>
<datasource formatted-name='Pharma Commercial Orders Mart' inline='true' version='18.1'>
  <connection class='textscan' directory='.' filename='{csv_filename}' />
  <aliases enabled='yes' />
  <column caption='Order Date' datatype='date' name='[order_date]' role='dimension' type='ordinal' />
  <column caption='Customer Name' datatype='string' name='[customer_name]' role='dimension' type='nominal' />
  <column caption='Therapeutic Area' datatype='string' name='[therapeutic_area]' role='dimension' type='nominal' />
  <column caption='Quantity' datatype='integer' name='[quantity]' role='measure' type='quantitative' />
  <column caption='Gross Amount' datatype='real' name='[gross_amount]' role='measure' type='quantitative' />
  <column caption='Rebate Discount' datatype='real' name='[rebate_discount]' role='measure' type='quantitative' />
  <column caption='Net Order Revenue' datatype='real' name='[net_order_revenue]' role='measure' type='quantitative' />
</datasource>
"""
    tds_path.write_text(tds_xml, encoding="utf-8")


class ELTWarehouseRunner:
    """Executes the DuckDB ELT pipeline mirroring Snowflake star-schema DDL."""

    def __init__(
        self,
        landing_dir: str | Path = "data/lake/s3_landing/raw/pharma_commercial",
        fallback_raw_dir: str | Path = "data/raw",
        db_path: str | Path = "data/warehouse/pharma_dw.duckdb",
        bi_export_dir: str | Path = "data/bi_exports",
    ) -> None:
        self.landing_dir = Path(landing_dir)
        self.fallback_raw_dir = Path(fallback_raw_dir)
        self.db_path = Path(db_path)
        self.bi_export_dir = Path(bi_export_dir)

    def _resolve_source_dir(self) -> Path:
        if (self.landing_dir / "orders.csv").exists():
            return self.landing_dir
        if (self.fallback_raw_dir / "orders.csv").exists():
            return self.fallback_raw_dir
        raise FileNotFoundError(
            f"No staged CSV files found in '{self.landing_dir}' or '{self.fallback_raw_dir}'."
        )

    def run(self) -> dict[str, Any]:
        """Execute staging, DQ quarantine, deduplication, SCD2 dims, fact build, and BI export."""
        started_at = datetime.now(timezone.utc)
        run_id = f"elt-{started_at.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
        source_dir = self._resolve_source_dir()

        schema_drift: dict[str, list[str]] = {}
        csv_paths: dict[str, Path] = {}
        for name, expected_cols in CANONICAL_SCHEMAS.items():
            path = source_dir / f"{name}.csv"
            info = _inspect_csv_schema(path, expected_cols)
            csv_paths[name] = path
            if info["drifted_columns"]:
                schema_drift[name] = info["drifted_columns"]

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.bi_export_dir.mkdir(parents=True, exist_ok=True)

        conn = duckdb.connect(str(self.db_path))
        try:
            self._init_schemas(conn)
            reconciliation = self._load_and_stage(conn, run_id, csv_paths)
            self._build_dimensions(conn)
            self._build_fact_and_view(conn)
            fk_report = self._verify_referential_integrity(conn)
            completed_at = datetime.now(timezone.utc)

            summary = self._record_audit_run(
                conn=conn,
                run_id=run_id,
                started_at=started_at,
                completed_at=completed_at,
                reconciliation=reconciliation,
                fk_report=fk_report,
                schema_drift=schema_drift,
            )
            exports = self._export_tableau_mart(conn)
            summary["bi_exports"] = exports
            return summary
        finally:
            conn.close()

    @staticmethod
    def _init_schemas(conn: duckdb.DuckDBPyConnection) -> None:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw_landing;")
        conn.execute("CREATE SCHEMA IF NOT EXISTS staging;")
        conn.execute("CREATE SCHEMA IF NOT EXISTS analytics_dw;")
        conn.execute("CREATE SCHEMA IF NOT EXISTS audit;")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS audit.audit_elt_runs (
                run_id              VARCHAR PRIMARY KEY,
                started_at          TIMESTAMPTZ NOT NULL,
                completed_at        TIMESTAMPTZ NOT NULL,
                status              VARCHAR NOT NULL,
                orders_raw_count    BIGINT NOT NULL,
                orders_loaded_count BIGINT NOT NULL,
                dq_rejected_count   BIGINT NOT NULL,
                dedup_dropped_count BIGINT NOT NULL,
                fk_integrity_passed BOOLEAN NOT NULL,
                reconciliation_json VARCHAR NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS audit.audit_dq_rejections (
                run_id           VARCHAR NOT NULL,
                source_table     VARCHAR NOT NULL,
                business_key     VARCHAR,
                rejection_reason VARCHAR NOT NULL,
                raw_payload      VARCHAR,
                rejected_at      TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            );
            """
        )

    def _load_and_stage(
        self,
        conn: duckdb.DuckDBPyConnection,
        run_id: str,
        csv_paths: dict[str, Path],
    ) -> dict[str, dict[str, int]]:
        for name, path in csv_paths.items():
            escaped = str(path).replace("'", "''")
            conn.execute(
                f"""
                CREATE OR REPLACE TABLE raw_landing.raw_{name} AS
                SELECT * FROM read_csv_auto('{escaped}', header=true, all_varchar=true);
                """
            )

        reconciliation: dict[str, dict[str, int]] = {}

        # Clear rejections for current run_id (fresh idempotent table load)
        conn.execute("DELETE FROM audit.audit_dq_rejections WHERE run_id = ?;", [run_id])

        # --- Customers ---
        conn.execute(
            """
            INSERT INTO audit.audit_dq_rejections (run_id, source_table, business_key, rejection_reason, raw_payload)
            SELECT ?, 'customers', customer_id, 'NULL_OR_BLANK_CUSTOMER_ID', to_json(raw_customers)
            FROM raw_landing.raw_customers
            WHERE NULLIF(TRIM(customer_id), '') IS NULL;
            """,
            [run_id],
        )
        conn.execute(
            """
            CREATE OR REPLACE TABLE staging.stg_customers AS
            SELECT
                TRIM(customer_id) AS customer_id,
                TRIM(customer_name) AS customer_name,
                TRIM(segment) AS segment,
                TRIM(region) AS region,
                TRIM(dea_license_tier) AS dea_license_tier,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM raw_landing.raw_customers
            WHERE NULLIF(TRIM(customer_id), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(customer_id), CAST(updated_at AS TIMESTAMPTZ)
                ORDER BY TRIM(customer_name)
            ) = 1;
            """
        )
        reconciliation["customers"] = self._reconcile_table(
            conn, "raw_landing.raw_customers", "staging.stg_customers", run_id, "customers"
        )

        # --- Products ---
        conn.execute(
            """
            INSERT INTO audit.audit_dq_rejections (run_id, source_table, business_key, rejection_reason, raw_payload)
            SELECT ?, 'products', product_id, 'NULL_OR_BLANK_PRODUCT_OR_NDC', to_json(raw_products)
            FROM raw_landing.raw_products
            WHERE NULLIF(TRIM(product_id), '') IS NULL OR NULLIF(TRIM(ndc_code), '') IS NULL;
            """,
            [run_id],
        )
        conn.execute(
            """
            CREATE OR REPLACE TABLE staging.stg_products AS
            SELECT
                TRIM(product_id) AS product_id,
                TRIM(ndc_code) AS ndc_code,
                TRIM(product_name) AS product_name,
                TRIM(therapeutic_area) AS therapeutic_area,
                TRIM(dosage_form) AS dosage_form,
                CAST(unit_wac_price AS DECIMAL(12,2)) AS unit_wac_price,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM raw_landing.raw_products
            WHERE NULLIF(TRIM(product_id), '') IS NOT NULL
              AND NULLIF(TRIM(ndc_code), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(product_id), CAST(updated_at AS TIMESTAMPTZ)
                ORDER BY TRIM(product_name)
            ) = 1;
            """
        )
        reconciliation["products"] = self._reconcile_table(
            conn, "raw_landing.raw_products", "staging.stg_products", run_id, "products"
        )

        # --- Orders ---
        conn.execute(
            """
            INSERT INTO audit.audit_dq_rejections (run_id, source_table, business_key, rejection_reason, raw_payload)
            SELECT
                ?,
                'orders',
                COALESCE(NULLIF(TRIM(order_id), ''), '<MISSING_ORDER_ID>'),
                CASE
                    WHEN NULLIF(TRIM(order_id), '') IS NULL THEN 'NULL_ORDER_ID'
                    WHEN NULLIF(TRIM(customer_id), '') IS NULL THEN 'NULL_CUSTOMER_ID'
                    WHEN NULLIF(TRIM(product_id), '') IS NULL THEN 'NULL_PRODUCT_ID'
                    WHEN TRY_CAST(quantity AS INTEGER) IS NULL OR TRY_CAST(quantity AS INTEGER) <= 0 THEN 'NON_POSITIVE_QUANTITY'
                    WHEN TRY_CAST(gross_amount AS DECIMAL(14,2)) IS NULL OR TRY_CAST(gross_amount AS DECIMAL(14,2)) < 0 THEN 'NEGATIVE_GROSS_AMOUNT'
                    ELSE 'UNKNOWN_DQ_ERROR'
                END,
                to_json(raw_orders)
            FROM raw_landing.raw_orders
            WHERE NULLIF(TRIM(order_id), '') IS NULL
               OR NULLIF(TRIM(customer_id), '') IS NULL
               OR NULLIF(TRIM(product_id), '') IS NULL
               OR TRY_CAST(quantity AS INTEGER) IS NULL
               OR TRY_CAST(quantity AS INTEGER) <= 0
               OR TRY_CAST(gross_amount AS DECIMAL(14,2)) IS NULL
               OR TRY_CAST(gross_amount AS DECIMAL(14,2)) < 0;
            """,
            [run_id],
        )
        conn.execute(
            """
            CREATE OR REPLACE TABLE staging.stg_orders AS
            SELECT
                TRIM(order_id) AS order_id,
                CAST(order_date AS DATE) AS order_date,
                TRIM(customer_id) AS customer_id,
                TRIM(product_id) AS product_id,
                CAST(quantity AS INTEGER) AS quantity,
                CAST(gross_amount AS DECIMAL(14,2)) AS gross_amount,
                TRIM(source_system) AS source_system,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM raw_landing.raw_orders
            WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
              AND NULLIF(TRIM(customer_id), '') IS NOT NULL
              AND NULLIF(TRIM(product_id), '') IS NOT NULL
              AND TRY_CAST(quantity AS INTEGER) > 0
              AND TRY_CAST(gross_amount AS DECIMAL(14,2)) >= 0
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(order_id)
                ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC
            ) = 1;
            """
        )
        reconciliation["orders"] = self._reconcile_table(
            conn, "raw_landing.raw_orders", "staging.stg_orders", run_id, "orders"
        )

        # --- Billing (deduplicate duplicate billing rows per order_id keeping latest updated_at) ---
        conn.execute(
            """
            INSERT INTO audit.audit_dq_rejections (run_id, source_table, business_key, rejection_reason, raw_payload)
            SELECT ?, 'billing', billing_id, 'NULL_ORDER_OR_BILLING_ID', to_json(raw_billing)
            FROM raw_landing.raw_billing
            WHERE NULLIF(TRIM(order_id), '') IS NULL OR NULLIF(TRIM(billing_id), '') IS NULL;
            """,
            [run_id],
        )
        conn.execute(
            """
            CREATE OR REPLACE TABLE staging.stg_billing AS
            SELECT
                TRIM(billing_id) AS billing_id,
                TRIM(order_id) AS order_id,
                CAST(billing_date AS DATE) AS billing_date,
                CAST(billed_amount AS DECIMAL(14,2)) AS billed_amount,
                CAST(rebate_discount AS DECIMAL(14,2)) AS rebate_discount,
                TRIM(billing_status) AS billing_status,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM raw_landing.raw_billing
            WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
              AND NULLIF(TRIM(billing_id), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(order_id)
                ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC, TRIM(billing_id) DESC
            ) = 1;
            """
        )
        reconciliation["billing"] = self._reconcile_table(
            conn, "raw_landing.raw_billing", "staging.stg_billing", run_id, "billing"
        )

        # --- Shipments ---
        conn.execute(
            """
            INSERT INTO audit.audit_dq_rejections (run_id, source_table, business_key, rejection_reason, raw_payload)
            SELECT ?, 'shipments', shipment_id, 'NULL_ORDER_OR_SHIPMENT_ID', to_json(raw_shipments)
            FROM raw_landing.raw_shipments
            WHERE NULLIF(TRIM(order_id), '') IS NULL OR NULLIF(TRIM(shipment_id), '') IS NULL;
            """,
            [run_id],
        )
        conn.execute(
            """
            CREATE OR REPLACE TABLE staging.stg_shipments AS
            SELECT
                TRIM(shipment_id) AS shipment_id,
                TRIM(order_id) AS order_id,
                CAST(ship_date AS DATE) AS ship_date,
                CAST(delivery_date AS DATE) AS delivery_date,
                TRIM(carrier) AS carrier,
                TRIM(shipment_status) AS shipment_status,
                CAST(promised_days AS INTEGER) AS promised_days,
                CAST(updated_at AS TIMESTAMPTZ) AS updated_at
            FROM raw_landing.raw_shipments
            WHERE NULLIF(TRIM(order_id), '') IS NOT NULL
              AND NULLIF(TRIM(shipment_id), '') IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY TRIM(order_id)
                ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC
            ) = 1;
            """
        )
        reconciliation["shipments"] = self._reconcile_table(
            conn, "raw_landing.raw_shipments", "staging.stg_shipments", run_id, "shipments"
        )

        return reconciliation

    @staticmethod
    def _reconcile_table(
        conn: duckdb.DuckDBPyConnection,
        raw_table: str,
        stg_table: str,
        run_id: str,
        source_name: str,
    ) -> dict[str, int]:
        raw_count = conn.execute(f"SELECT COUNT(*) FROM {raw_table};").fetchone()[0]
        stg_count = conn.execute(f"SELECT COUNT(*) FROM {stg_table};").fetchone()[0]
        dq_rejected = conn.execute(
            "SELECT COUNT(*) FROM audit.audit_dq_rejections WHERE run_id = ? AND source_table = ?;",
            [run_id, source_name],
        ).fetchone()[0]
        dedup_dropped = raw_count - dq_rejected - stg_count
        return {
            "raw_count": int(raw_count),
            "staged_count": int(stg_count),
            "dq_rejected": int(dq_rejected),
            "dedup_dropped": int(dedup_dropped),
        }

    @staticmethod
    def _build_dimensions(conn: duckdb.DuckDBPyConnection) -> None:
        # 1. dim_date covering 2026-01-01 to 2026-12-31
        conn.execute(
            """
            CREATE OR REPLACE TABLE analytics_dw.dim_date AS
            SELECT
                CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
                CAST(d AS DATE) AS full_date,
                EXTRACT(YEAR FROM d)::INTEGER AS year,
                EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
                EXTRACT(MONTH FROM d)::INTEGER AS month,
                strftime(d, '%B') AS month_name,
                EXTRACT(DAY FROM d)::INTEGER AS day_of_month,
                EXTRACT(WEEK FROM d)::INTEGER AS week_of_year,
                EXTRACT(ISODOW FROM d) IN (6, 7) AS is_weekend,
                'FY' || EXTRACT(YEAR FROM d)::VARCHAR || '-Q' || EXTRACT(QUARTER FROM d)::VARCHAR AS fiscal_quarter
            FROM generate_series(DATE '2026-01-01', DATE '2026-12-31', INTERVAL 1 DAY) AS t(d);
            """
        )

        # 2. dim_customer (SCD Type 2)
        conn.execute(
            """
            CREATE OR REPLACE TABLE analytics_dw.dim_customer AS
            WITH windowed AS (
                SELECT
                    customer_id,
                    customer_name,
                    segment,
                    region,
                    dea_license_tier,
                    updated_at AS effective_from,
                    COALESCE(
                        LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at ASC),
                        TIMESTAMPTZ '9999-12-31 23:59:59+00'
                    ) AS effective_to,
                    LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at ASC) IS NULL AS is_current,
                    sha256(
                        customer_id || '|' || customer_name || '|' || segment || '|' || region || '|' || dea_license_tier
                    ) AS record_hash
                FROM staging.stg_customers
            )
            SELECT
                ROW_NUMBER() OVER (ORDER BY customer_id, effective_from) AS customer_sk,
                *
            FROM windowed;
            """
        )

        # 3. dim_product (SCD Type 2)
        conn.execute(
            """
            CREATE OR REPLACE TABLE analytics_dw.dim_product AS
            WITH windowed AS (
                SELECT
                    product_id,
                    ndc_code,
                    product_name,
                    therapeutic_area,
                    dosage_form,
                    unit_wac_price,
                    updated_at AS effective_from,
                    COALESCE(
                        LEAD(updated_at) OVER (PARTITION BY product_id ORDER BY updated_at ASC),
                        TIMESTAMPTZ '9999-12-31 23:59:59+00'
                    ) AS effective_to,
                    LEAD(updated_at) OVER (PARTITION BY product_id ORDER BY updated_at ASC) IS NULL AS is_current,
                    sha256(
                        product_id || '|' || ndc_code || '|' || product_name || '|' || therapeutic_area || '|' || CAST(unit_wac_price AS VARCHAR)
                    ) AS record_hash
                FROM staging.stg_products
            )
            SELECT
                ROW_NUMBER() OVER (ORDER BY product_id, effective_from) AS product_sk,
                *
            FROM windowed;
            """
        )

    @staticmethod
    def _build_fact_and_view(conn: duckdb.DuckDBPyConnection) -> None:
        conn.execute(
            """
            CREATE OR REPLACE TABLE analytics_dw.fact_commercial_orders AS
            SELECT
                ROW_NUMBER() OVER (ORDER BY o.order_date, o.order_id) AS order_sk,
                o.order_id,
                CAST(strftime(o.order_date, '%Y%m%d') AS INTEGER) AS order_date_key,
                CAST(strftime(s.ship_date, '%Y%m%d') AS INTEGER) AS ship_date_key,
                c.customer_sk,
                p.product_sk,
                o.quantity,
                o.gross_amount,
                COALESCE(b.rebate_discount, CAST(0.00 AS DECIMAL(14,2))) AS rebate_discount,
                CAST(o.gross_amount - COALESCE(b.rebate_discount, 0.00) AS DECIMAL(14,2)) AS net_order_revenue,
                COALESCE(b.billing_status, 'Unbilled') AS billing_status,
                COALESCE(s.shipment_status, 'Pending') AS shipment_status,
                s.carrier,
                DATEDIFF('day', o.order_date, s.delivery_date) AS lead_time_days,
                CASE
                    WHEN s.delivery_date IS NOT NULL AND DATEDIFF('day', o.order_date, s.delivery_date) <= s.promised_days
                    THEN TRUE
                    ELSE FALSE
                END AS is_on_time,
                o.source_system,
                CURRENT_TIMESTAMP AS loaded_at
            FROM staging.stg_orders o
            JOIN analytics_dw.dim_customer c
              ON o.customer_id = c.customer_id
             AND CAST(o.order_date AS TIMESTAMPTZ) >= c.effective_from
             AND CAST(o.order_date AS TIMESTAMPTZ) < c.effective_to
            JOIN analytics_dw.dim_product p
              ON o.product_id = p.product_id
             AND CAST(o.order_date AS TIMESTAMPTZ) >= p.effective_from
             AND CAST(o.order_date AS TIMESTAMPTZ) < p.effective_to
            LEFT JOIN staging.stg_billing b
              ON o.order_id = b.order_id
            LEFT JOIN staging.stg_shipments s
              ON o.order_id = s.order_id;
            """
        )

        conn.execute(
            """
            CREATE OR REPLACE VIEW analytics_dw.vw_tableau_orders_mart AS
            SELECT
                f.order_id,
                d.full_date AS order_date,
                d.year AS order_year,
                d.quarter AS order_quarter,
                d.month_name AS order_month_name,
                d.fiscal_quarter,
                c.customer_id,
                c.customer_name,
                c.segment AS customer_segment,
                c.region AS customer_region,
                c.dea_license_tier,
                p.product_id,
                p.ndc_code,
                p.product_name,
                p.therapeutic_area,
                p.dosage_form,
                p.unit_wac_price,
                f.quantity,
                f.gross_amount,
                f.rebate_discount,
                f.net_order_revenue,
                f.billing_status,
                f.shipment_status,
                f.carrier,
                f.lead_time_days,
                f.is_on_time,
                f.source_system
            FROM analytics_dw.fact_commercial_orders f
            JOIN analytics_dw.dim_date d ON f.order_date_key = d.date_key
            JOIN analytics_dw.dim_customer c ON f.customer_sk = c.customer_sk
            JOIN analytics_dw.dim_product p ON f.product_sk = p.product_sk;
            """
        )

    @staticmethod
    def _verify_referential_integrity(conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        orphan_customers = conn.execute(
            """
            SELECT COUNT(*)
            FROM analytics_dw.fact_commercial_orders f
            LEFT JOIN analytics_dw.dim_customer c ON f.customer_sk = c.customer_sk
            WHERE c.customer_sk IS NULL;
            """
        ).fetchone()[0]
        orphan_products = conn.execute(
            """
            SELECT COUNT(*)
            FROM analytics_dw.fact_commercial_orders f
            LEFT JOIN analytics_dw.dim_product p ON f.product_sk = p.product_sk
            WHERE p.product_sk IS NULL;
            """
        ).fetchone()[0]
        orphan_dates = conn.execute(
            """
            SELECT COUNT(*)
            FROM analytics_dw.fact_commercial_orders f
            LEFT JOIN analytics_dw.dim_date d ON f.order_date_key = d.date_key
            WHERE d.date_key IS NULL;
            """
        ).fetchone()[0]

        passed = (orphan_customers == 0) and (orphan_products == 0) and (orphan_dates == 0)
        return {
            "passed": passed,
            "orphan_customer_sk": int(orphan_customers),
            "orphan_product_sk": int(orphan_products),
            "orphan_order_date_key": int(orphan_dates),
        }

    def _record_audit_run(
        self,
        *,
        conn: duckdb.DuckDBPyConnection,
        run_id: str,
        started_at: datetime,
        completed_at: datetime,
        reconciliation: dict[str, dict[str, int]],
        fk_report: dict[str, Any],
        schema_drift: dict[str, list[str]],
    ) -> dict[str, Any]:
        fact_count = int(conn.execute("SELECT COUNT(*) FROM analytics_dw.fact_commercial_orders;").fetchone()[0])
        total_dq_rejected = sum(v["dq_rejected"] for v in reconciliation.values())
        total_dedup_dropped = sum(v["dedup_dropped"] for v in reconciliation.values())
        orders_raw = reconciliation["orders"]["raw_count"]
        status = "SUCCESS" if fk_report["passed"] else "FAILED_INTEGRITY"

        payload = {
            "reconciliation": reconciliation,
            "fk_integrity": fk_report,
            "schema_drift_detected": schema_drift,
            "fact_orders_count": fact_count,
        }

        conn.execute(
            """
            INSERT INTO audit.audit_elt_runs (
                run_id, started_at, completed_at, status,
                orders_raw_count, orders_loaded_count, dq_rejected_count,
                dedup_dropped_count, fk_integrity_passed, reconciliation_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            [
                run_id,
                started_at,
                completed_at,
                status,
                orders_raw,
                fact_count,
                total_dq_rejected,
                total_dedup_dropped,
                fk_report["passed"],
                json.dumps(payload),
            ],
        )

        return {
            "run_id": run_id,
            "status": status,
            "db_path": str(self.db_path),
            "orders_raw_count": orders_raw,
            "fact_orders_count": fact_count,
            "dq_rejected_count": total_dq_rejected,
            "dedup_dropped_count": total_dedup_dropped,
            "fk_integrity": fk_report,
            "reconciliation": reconciliation,
            "schema_drift_detected": schema_drift,
        }

    def _export_tableau_mart(self, conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        csv_path = self.bi_export_dir / "tableau_orders_mart.csv"
        tds_path = self.bi_export_dir / "tableau_orders_mart.tds"
        meta_path = self.bi_export_dir / "tableau_schema_metadata.json"

        escaped_csv = str(csv_path).replace("'", "''")
        conn.execute(
            f"""
            COPY (
                SELECT * FROM analytics_dw.vw_tableau_orders_mart
                ORDER BY order_date, order_id
            ) TO '{escaped_csv}' (HEADER, DELIMITER ',');
            """
        )
        _write_tableau_tds(tds_path, csv_path.name)

        describe_rows = conn.execute("DESCRIBE analytics_dw.vw_tableau_orders_mart;").fetchall()
        row_count = int(conn.execute("SELECT COUNT(*) FROM analytics_dw.vw_tableau_orders_mart;").fetchone()[0])

        metadata = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "mart_name": "vw_tableau_orders_mart",
            "csv_path": str(csv_path),
            "tableau_datasource_path": str(tds_path),
            "hyper_target_table": "Extract.PharmaCommercialOrders",
            "row_count": row_count,
            "columns": [{"name": row[0], "type": row[1]} for row in describe_rows],
        }
        meta_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

        return {
            "csv_path": str(csv_path),
            "tds_path": str(tds_path),
            "metadata_path": str(meta_path),
            "row_count": row_count,
        }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run DuckDB ELT star-schema transformations.")
    parser.add_argument("--landing-dir", default="data/lake/s3_landing/raw/pharma_commercial")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--db-path", default="data/warehouse/pharma_dw.duckdb")
    parser.add_argument("--bi-export-dir", default="data/bi_exports")
    args = parser.parse_args(argv)

    runner = ELTWarehouseRunner(
        landing_dir=args.landing_dir,
        fallback_raw_dir=args.raw_dir,
        db_path=args.db_path,
        bi_export_dir=args.bi_export_dir,
    )
    summary = runner.run()
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
