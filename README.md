# Cloud Data Warehouse ELT & RAG Metadata SQL Assistant

An end-to-end **cloud ELT pipeline** (**AWS S3 / Azure Data Lake Storage Gen2 -> Snowflake / DuckDB Dimensional Star Schema -> Tableau BI Dataset**) paired with a **Python Retrieval-Augmented Generation (RAG) Metadata & SQL Assistant** built with Streamlit, scikit-learn / sentence-transformers, and DuckDB SQL validation.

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
├── data/                               # Generated raw CSVs, simulated lakes, DuckDB, BI & RAG index
├── .env.example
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

Expected pipeline output:

```text
                Cloud ELT & Star-Schema Reconciliation                 
┏━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┓
┃ Source Table ┃ Raw Rows ┃ DQ Rejected ┃ Dedup Dropped ┃ Staged Rows ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━┩
│ customers    │       19 │           1 │             1 │          17 │
│ products     │       12 │           1 │             0 │          11 │
│ orders       │      204 │           3 │             1 │         200 │
│ billing      │      221 │           1 │            20 │         200 │
│ shipments    │      200 │           0 │             0 │         200 │
└──────────────┴──────────┴─────────────┴───────────────┴─────────────┘
```

### 3. Launch the Streamlit RAG & SQL Assistant

```bash
streamlit run app.py
```

Try asking:
- *"Which table tracks net order revenue and how are duplicate billing rows filtered?"*
- *"What is our Gross-to-Net (GTN) discount percentage by therapeutic area?"*
- *"Which records were quarantined in audit_dq_rejections?"*
- *"How is SCD Type 2 tracked on dim_customer?"*

### 4. One-Click Deploy to Render (`render.yaml` Blueprint)

1. Connect this repository on the [Render Dashboard](https://dashboard.render.com/blueprints) and click **New Blueprint Instance**.
2. Render builds the container from `Dockerfile`, runs `python run_pipeline.py --local-mode` on startup to populate DuckDB + Tableau exports + the TF-IDF RAG index, and exposes the Streamlit UI on `$PORT`.
3. *(Optional)* Add `GEMINI_API_KEY` or `OPENAI_API_KEY` in Render environment variables if you want LLM-synthesized SQL instead of the built-in schema-grounded synthesizer.

### 5. Run the Automated `pytest` Suite

```bash
pytest --cov=ingestion --cov=warehouse --cov=rag_assistant --cov-report=term-missing
```

---

## Interview Talking Points

1. **Multi-Cloud Storage Abstraction:** `StorageConnector` cleanly decouples ingestion from cloud vendors (`AWSS3Connector` via `boto3`, `AzureADLSConnector` via `azure-storage-file-datalake`, and `LocalLandingConnector` for zero-cost local CI/testing).
2. **Snowflake-Compatible DuckDB ELT:** `warehouse/transform_elt.py` mirrors Snowflake SQL idioms (`QUALIFY ROW_NUMBER()`, `LEAD()` SCD Type 2 windowing, `CLUSTER BY` DDL) in an embedded DuckDB engine—enabling deterministic local integration tests without burning Snowflake compute credits.
3. **Observability & Data Quality Guarantees:** Every ELT execution logs raw counts, quarantined records (`audit.audit_dq_rejections`), deduplicated drops, schema drift columns, and zero-orphan foreign-key checks into `audit.audit_elt_runs`.
4. **Grounded RAG SQL Assistant with Guardrails:** Metadata chunks are indexed directly from the authoritative DDL, YAML data dictionary, and ELT transformation source code. Every generated query is checked for read-only `SELECT`/`WITH` compliance and validated with DuckDB `EXPLAIN` before returning results.
