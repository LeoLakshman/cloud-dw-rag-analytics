-- ============================================================================
-- Snowflake Cloud Data Warehouse DDL: Pharma Commercial Analytics
-- Target Platform: Snowflake Enterprise Edition
-- Architecture: Multi-Cloud Landing (S3 / ADLS Gen2) -> STAGING -> ANALYTICS_DW
-- ============================================================================

CREATE DATABASE IF NOT EXISTS PHARMA_COMMERCIAL_DW;
USE DATABASE PHARMA_COMMERCIAL_DW;

CREATE SCHEMA IF NOT EXISTS RAW_LANDING;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS ANALYTICS_DW;
CREATE SCHEMA IF NOT EXISTS AUDIT;

-- ----------------------------------------------------------------------------
-- File Formats & Cloud External Stages (AWS S3 / Azure ADLS Gen2)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FILE FORMAT RAW_LANDING.CSV_RFC4180_FMT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL', 'null')
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

-- AWS S3 Landing Stage (Storage Integration)
CREATE OR REPLACE STAGE RAW_LANDING.S3_PHARMA_STAGE
    URL = 's3://pharma-commercial-landing/raw/pharma_commercial/'
    STORAGE_INTEGRATION = AWS_S3_PHARMA_INT
    FILE_FORMAT = RAW_LANDING.CSV_RFC4180_FMT;

-- Azure ADLS Gen2 Landing Stage
CREATE OR REPLACE STAGE RAW_LANDING.ADLS_PHARMA_STAGE
    URL = 'azure://pharmacommercial.dfs.core.windows.net/commercial-raw/raw/pharma_commercial/'
    STORAGE_INTEGRATION = AZURE_ADLS_PHARMA_INT
    FILE_FORMAT = RAW_LANDING.CSV_RFC4180_FMT;

-- ----------------------------------------------------------------------------
-- Audit & Data-Quality Observability Tables
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE AUDIT.AUDIT_ELT_RUNS (
    run_id              VARCHAR(64)   PRIMARY KEY,
    started_at          TIMESTAMP_TZ  NOT NULL,
    completed_at        TIMESTAMP_TZ  NOT NULL,
    status              VARCHAR(20)   NOT NULL,
    orders_raw_count    NUMBER(12,0)  NOT NULL,
    orders_loaded_count NUMBER(12,0)  NOT NULL,
    dq_rejected_count   NUMBER(12,0)  NOT NULL,
    dedup_dropped_count NUMBER(12,0)  NOT NULL,
    fk_integrity_passed BOOLEAN       NOT NULL,
    reconciliation_json VARIANT
);

CREATE OR REPLACE TABLE AUDIT.AUDIT_DQ_REJECTIONS (
    rejection_id        NUMBER AUTOINCREMENT PRIMARY KEY,
    run_id              VARCHAR(64)   NOT NULL,
    source_table        VARCHAR(64)   NOT NULL,
    business_key        VARCHAR(128),
    rejection_reason    VARCHAR(256)  NOT NULL,
    raw_payload         VARIANT,
    rejected_at         TIMESTAMP_TZ  DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- Staging Layer (Deduplicated via QUALIFY ROW_NUMBER())
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE STAGING.STG_ORDERS (
    order_id            VARCHAR(64)   NOT NULL,
    order_date          DATE          NOT NULL,
    customer_id         VARCHAR(64)   NOT NULL,
    product_id          VARCHAR(64)   NOT NULL,
    quantity            NUMBER(12,0)  NOT NULL,
    gross_amount        NUMBER(14,2)  NOT NULL,
    source_system       VARCHAR(32)   NOT NULL,
    updated_at          TIMESTAMP_TZ  NOT NULL
);

CREATE OR REPLACE TABLE STAGING.STG_BILLING (
    billing_id          VARCHAR(64)   NOT NULL,
    order_id            VARCHAR(64)   NOT NULL,
    billing_date        DATE          NOT NULL,
    billed_amount       NUMBER(14,2)  NOT NULL,
    rebate_discount     NUMBER(14,2)  NOT NULL,
    billing_status      VARCHAR(32)   NOT NULL,
    updated_at          TIMESTAMP_TZ  NOT NULL
);

CREATE OR REPLACE TABLE STAGING.STG_SHIPMENTS (
    shipment_id         VARCHAR(64)   NOT NULL,
    order_id            VARCHAR(64)   NOT NULL,
    ship_date           DATE          NOT NULL,
    delivery_date       DATE          NOT NULL,
    carrier             VARCHAR(64)   NOT NULL,
    shipment_status     VARCHAR(32)   NOT NULL,
    promised_days       NUMBER(6,0)   NOT NULL,
    updated_at          TIMESTAMP_TZ  NOT NULL
);

-- ----------------------------------------------------------------------------
-- Dimensional Star Schema (ANALYTICS_DW) with Clustering & SCD Type 2
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE ANALYTICS_DW.DIM_DATE (
    date_key            NUMBER(8,0)   PRIMARY KEY,
    full_date           DATE          NOT NULL UNIQUE,
    year                NUMBER(4,0)   NOT NULL,
    quarter             NUMBER(1,0)   NOT NULL,
    month               NUMBER(2,0)   NOT NULL,
    month_name          VARCHAR(16)   NOT NULL,
    day_of_month        NUMBER(2,0)   NOT NULL,
    week_of_year        NUMBER(2,0)   NOT NULL,
    is_weekend          BOOLEAN       NOT NULL,
    fiscal_quarter      VARCHAR(10)   NOT NULL
);

CREATE OR REPLACE TABLE ANALYTICS_DW.DIM_CUSTOMER (
    customer_sk         NUMBER(12,0)  PRIMARY KEY,
    customer_id         VARCHAR(64)   NOT NULL,
    customer_name       VARCHAR(256)  NOT NULL,
    segment             VARCHAR(64)   NOT NULL,
    region              VARCHAR(64)   NOT NULL,
    dea_license_tier    VARCHAR(32)   NOT NULL,
    effective_from      TIMESTAMP_TZ  NOT NULL,
    effective_to        TIMESTAMP_TZ  NOT NULL,
    is_current          BOOLEAN       NOT NULL,
    record_hash         VARCHAR(64)   NOT NULL
)
CLUSTER BY (customer_id, is_current);

CREATE OR REPLACE TABLE ANALYTICS_DW.DIM_PRODUCT (
    product_sk          NUMBER(12,0)  PRIMARY KEY,
    product_id          VARCHAR(64)   NOT NULL,
    ndc_code            VARCHAR(32)   NOT NULL,
    product_name        VARCHAR(256)  NOT NULL,
    therapeutic_area    VARCHAR(64)   NOT NULL,
    dosage_form         VARCHAR(64)   NOT NULL,
    unit_wac_price      NUMBER(12,2)  NOT NULL,
    effective_from      TIMESTAMP_TZ  NOT NULL,
    effective_to        TIMESTAMP_TZ  NOT NULL,
    is_current          BOOLEAN       NOT NULL,
    record_hash         VARCHAR(64)   NOT NULL
)
CLUSTER BY (therapeutic_area, product_id);

CREATE OR REPLACE TABLE ANALYTICS_DW.FACT_COMMERCIAL_ORDERS (
    order_sk            NUMBER(12,0)  PRIMARY KEY,
    order_id            VARCHAR(64)   NOT NULL UNIQUE,
    order_date_key      NUMBER(8,0)   NOT NULL REFERENCES ANALYTICS_DW.DIM_DATE(date_key),
    ship_date_key       NUMBER(8,0)   REFERENCES ANALYTICS_DW.DIM_DATE(date_key),
    customer_sk         NUMBER(12,0)  NOT NULL REFERENCES ANALYTICS_DW.DIM_CUSTOMER(customer_sk),
    product_sk          NUMBER(12,0)  NOT NULL REFERENCES ANALYTICS_DW.DIM_PRODUCT(product_sk),
    quantity            NUMBER(12,0)  NOT NULL,
    gross_amount        NUMBER(14,2)  NOT NULL,
    rebate_discount     NUMBER(14,2)  NOT NULL,
    net_order_revenue   NUMBER(14,2)  NOT NULL,
    billing_status      VARCHAR(32)   NOT NULL,
    shipment_status     VARCHAR(32)   NOT NULL,
    carrier             VARCHAR(64),
    lead_time_days      NUMBER(6,0),
    is_on_time          BOOLEAN       NOT NULL,
    source_system       VARCHAR(32)   NOT NULL,
    loaded_at           TIMESTAMP_TZ  DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (order_date_key, customer_sk);

-- ----------------------------------------------------------------------------
-- Tableau Consumption Layer View
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW ANALYTICS_DW.VW_TABLEAU_ORDERS_MART AS
SELECT
    f.order_id,
    d.full_date                 AS order_date,
    d.year                      AS order_year,
    d.quarter                   AS order_quarter,
    d.month_name                AS order_month_name,
    d.fiscal_quarter,
    c.customer_id,
    c.customer_name,
    c.segment                   AS customer_segment,
    c.region                    AS customer_region,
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
FROM ANALYTICS_DW.FACT_COMMERCIAL_ORDERS f
JOIN ANALYTICS_DW.DIM_DATE d     ON f.order_date_key = d.date_key
JOIN ANALYTICS_DW.DIM_CUSTOMER c ON f.customer_sk = c.customer_sk
JOIN ANALYTICS_DW.DIM_PRODUCT p  ON f.product_sk = p.product_sk;
