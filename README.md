# Cloud Data Warehouse ELT & RAG Metadata SQL Assistant

[![Live Streamlit App](https://img.shields.io/badge/Live%20Streamlit%20App-Render-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://cloud-dw-rag-analytics.onrender.com)
[![Snowflake DDL](https://img.shields.io/badge/Snowflake-Star%20Schema-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)](warehouse/snowflake_ddl.sql)
[![DuckDB](https://img.shields.io/badge/DuckDB-Local%20ELT-FFF000?style=for-the-badge&logo=duckdb&logoColor=black)](warehouse/transform_elt.py)
[![Multi-Cloud](https://img.shields.io/badge/AWS%20S3%20%7C%20Azure%20ADLS-Ingestion-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white)](ingestion/cloud_loader.py)
[![Pytest](https://img.shields.io/badge/Tests-5%20Passing-22C55E?style=for-the-badge&logo=pytest&logoColor=white)](#5-run-the-automated-pytest-suite)

An end-to-end **cloud ELT pipeline** (**AWS S3 / Azure Data Lake Storage Gen2 → Snowflake / DuckDB Dimensional Star Schema → Tableau BI Dataset**) paired with a **Python Retrieval-Augmented Generation (RAG) Metadata & SQL Assistant** built with Streamlit, scikit-learn / sentence-transformers, and live DuckDB `EXPLAIN` SQL validation.

---

## Live Interactive Demo

| Surface | Live URL | What to Try |
| :--- | :--- | :--- |
| **RAG SQL Assistant & BI Explorer** | https://cloud-dw-rag-analytics.onrender.com | Ask *"Which table tracks net order revenue and how are duplicate billing rows filtered?"*, inspect cosine-scored DDL/YAML citations, edit & run live SQL against DuckDB, and download `tableau_orders_mart.csv` |

> **Note:** Hosted on Render Free Tier — if idle for 15+ minutes, the initial load takes ~30–60s while the container wakes up and runs `run_pipeline.py --local-mode`.

---

## Architecture & Data Flow

```
+----------------------------------------------------------------------------------+
|                       1. SYNTHETIC PHARMA DATA & CLOUD INGESTION                 |
|  ingestion/data_generator.py  -->  customers, products, orders, billing, ship    |
|  (Injects null keys, duplicate billing rows, negative qty, SCD2, schema drift)   |
+-----------------------------------------+----------------------------------------+
                                          |
             +----------------------------+----------------------------+
             v                                                         v
+------------------------------+                         +------------------------------+
|  AWS S3 Connector (boto3)    |                         | Azure ADLS Gen2 Connector    |
|  --local-mode: s3_landing/   |                         | --local-mode: adls_landing/  |
+--------------+---------------+                         +--------------+---------------+
               |                                                        |
               +----------------------------+---------------------------+
                                            v
+----------------------------------------------------------------------------------+
|                    2. SNOWFLAKE DDL & DUCKDB ELT PIPELINE                        |
|  warehouse/snowflake_ddl.sql  |  warehouse/transform_elt.py                      |
|  - Schema Drift Detection     |  - Null/Negative Quarantine (audit_dq_rejections)|
|  - QUALIFY ROW_NUMBER() Dedupe|  - SCD Type 2 Dimensions (dim_customer/product)  |
|  - Star Schema Fact Load      |  - Row Reconciliation & FK Integrity Checks      |
+------------------------------------+----------------------------------+----------+
                                     |                                  |
                                     v                                  v
                    +----------------------------------+   +-----------------------+
                    | 3. TABLEAU BI MART EXPORTS       |   | 4. RAG METADATA INDEX |
                    | - tableau_orders_mart.csv        |   | - snowflake_ddl.sql   |
                    | - tableau_orders_mart.tds        |   | - data_dictionary.yaml|
                    | - tableau_schema_metadata.json   |   | - transform_elt.py    |
                    +----------------------------------+   +-----------+-----------+
                                                                       |
                                                                       v
                                                       +---------------------------+
                                                       | 5. STREAMLIT SQL ASSISTANT|
                                                       | - Citations + Cosine Score|
                                                       | - DuckDB EXPLAIN Validator|
                                                       | - Live Query Preview      |
                                                       +---------------------------+
```

---

## Snowflake Star-Schema ERD

```
                     +-------------------------+
                     |        DIM_DATE         |
                     |-------------------------|
                     | PK date_key (YYYYMMDD)  |
                     |    full_date            |
                     |    year, quarter, month |
                     |    fiscal_quarter       |
                     +------------+------------+
                                  |
                                  | 1:N (order_date_key / ship_date_key)
                                  v
+-------------------------+  +-------------------------------+  +-------------------------+
|      DIM_CUSTOMER       |  |    FACT_COMMERCIAL_ORDERS     |  |       DIM_PRODUCT       |
|-------------------------|  |-------------------------------|  |-------------------------|
| PK customer_sk          |  | PK order_sk                   |  | PK product_sk           |
|    customer_id          |<-| FK customer_sk                |->|    product_id           |
|    customer_name        |  | FK product_sk                 |  |    ndc_code             |
|    segment, region      |  | FK order_date_key             |  |    product_name         |
|    dea_license_tier     |  | FK ship_date_key              |  |    therapeutic_area     |
|    effective_from       |  |    order_id (UNIQUE)          |  |    unit_wac_price       |
|    effective_to         |  |    quantity, gross_amount     |  |    effective_from       |
|    is_current           |  |    rebate_discount            |  |    effective_to         |
|    record_hash          |  |    net_order_revenue          |  |    is_current           |
| CLUSTER BY (id, curr)   |  |    billing_status, is_on_time |  |    record_hash          |
+-------------------------+  | CLUSTER BY (date_key, cust)   |  | CLUSTER BY (area, id)   |
                             +-------------------------------+  +-------------------------+
```

---

## Repository Structure

```text
cloud-dw-rag-analytics/
├── app.py                              # Interactive Streamlit RAG SQL Assistant & BI Explorer
├── run_pipeline.py                     # End-to-end CLI orchestrator (Ingest -> ELT -> BI -> RAG)
├── ingestion/
│   ├── data_generator.py               # Synthetic pharma orders/billing/shipments with DQ edge cases
│   └── cloud_loader.py                 # AWS S3 (boto3), Azure ADLS Gen2, & --local-mode connectors
├── warehouse/
│   ├── snowflake_ddl.sql               # Production Snowflake DDL (stages, audit, SCD2, star schema)
│   └── transform_elt.py                # DuckDB ELT runner, DQ quarantine, reconciliation & BI export
├── rag_assistant/
│   ├── indexer.py                      # Chunks DDL, YAML dictionary, & ELT rules (TF-IDF / ST)
│   └── retriever.py                    # Cosine similarity retriever, SQL synthesizer, & EXPLAIN check
├── docs/
│   └── data_dictionary.yaml            # Table grains, columns, ELT rules, and pharma KPI formulas
├── tests/
│   ├── test_ingestion.py               # Synthetic DQ edge cases & local/mocked S3/ADLS connectors
│   ├── test_elt_warehouse.py           # Deduplication, SCD2, reconciliation, FK checks & BI exports
│   └── test_rag_assistant.py           # Retrieval relevance, DuckDB SQL validation & guardrails
├── render.yaml                         # One-click Render Blueprint deployment
├── Dockerfile                          # Container image running ELT bootstrap + Streamlit UI
├── pyproject.toml
└── requirements.txt
```

---

## Local Quickstart

### 1. Create Virtual Environment & Install Dependencies

```bash
cd cloud-dw-rag-analytics
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Run the Full Pipeline Locally (Zero Cloud Keys Required)

```bash
python run_pipeline.py --local-mode
```

### 3. Launch the Streamlit RAG & SQL Assistant

```bash
streamlit run app.py
```

### 4. One-Click Deploy to Render (`render.yaml` Blueprint)

Connect this repo on [Render Blueprints](https://dashboard.render.com/blueprints) — the [Dockerfile](Dockerfile) runs `python run_pipeline.py --local-mode` on startup and launches Streamlit on `$PORT`.

### 5. Run the Automated `pytest` Suite

```bash
pytest --cov=ingestion --cov=warehouse --cov=rag_assistant --cov-report=term-missing
```

---

## Interview Talking Points

1. **Multi-Cloud Storage Abstraction:** `StorageConnector` decouples ingestion from cloud vendors (`AWSS3Connector` via `boto3`, `AzureADLSConnector` via `azure-storage-file-datalake`, and `LocalLandingConnector` for zero-cost local CI/testing).
2. **Snowflake-Compatible DuckDB ELT:** `warehouse/transform_elt.py` mirrors Snowflake SQL idioms (`QUALIFY ROW_NUMBER()`, `LEAD()` SCD Type 2 windowing, `CLUSTER BY` DDL) in an embedded DuckDB engine for deterministic local integration testing.
3. **Observability & Data Quality Guarantees:** Every ELT execution logs raw counts, quarantined records (`audit.audit_dq_rejections`), deduplicated drops, schema drift columns, and zero-orphan foreign-key checks into `audit.audit_elt_runs`.
4. **Grounded RAG SQL Assistant with Guardrails:** Metadata chunks are indexed directly from the authoritative DDL, YAML data dictionary, and ELT transformation source code. Every generated query is checked for read-only `SELECT`/`WITH` compliance and validated with DuckDB `EXPLAIN` before returning results.

<!-- repo-gardener:start -->
---

<sub>Automated hygiene check by **repo-gardener** · Last verified: 2026-12-25 16:17 UTC · Markdown docs audited: 1 · Checks passed: 5/5</sub>
<!-- repo-gardener:end -->
