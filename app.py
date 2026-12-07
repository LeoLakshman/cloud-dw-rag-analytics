"""Streamlit UI for the Cloud DW RAG Metadata & SQL Assistant + Tableau BI Explorer."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from rag_assistant.retriever import MetadataRAGAssistant
from run_pipeline import run_full_pipeline

DB_PATH = Path("data/warehouse/pharma_dw.duckdb")
BI_CSV_PATH = Path("data/bi_exports/tableau_orders_mart.csv")

st.set_page_config(
    page_title="Cloud DW RAG & SQL Assistant",
    page_icon="🧬",
    layout="wide",
)

st.title("Cloud Data Warehouse & RAG SQL Assistant")
st.caption(
    "Multi-Cloud ELT (S3 / ADLS Gen2 -> Snowflake / DuckDB Star Schema -> Tableau) "
    "with Schema-Grounded Metadata Retrieval & SQL Validation"
)

with st.sidebar:
    st.header("Pipeline Controls")
    if st.button("Run / Rebuild ELT & RAG Index", type="primary"):
        with st.spinner("Running local S3/ADLS ingestion, DuckDB ELT, Tableau export, and RAG indexing..."):
            summary = run_full_pipeline(local_mode=True, num_orders=200)
        st.success(
            f"Loaded {summary['warehouse']['fact_orders_count']} orders | "
            f"Indexed {summary['rag_index']['chunk_count']} RAG chunks"
        )
        st.cache_resource.clear()

    top_k = st.slider("Retrieved Citations (top_k)", min_value=2, max_value=8, value=4)
    st.markdown("---")
    st.markdown(f"**DuckDB Warehouse:** `{'Ready' if DB_PATH.exists() else 'Not Built'}`")
    st.markdown(f"**Tableau Export:** `{'Ready' if BI_CSV_PATH.exists() else 'Not Built'}`")


@st.cache_resource
def get_assistant() -> MetadataRAGAssistant:
    return MetadataRAGAssistant()


if not DB_PATH.exists():
    st.info("Warehouse not initialized yet. Click **Run / Rebuild ELT & RAG Index** in the sidebar to bootstrap.")

tab_rag, tab_bi = st.tabs(["RAG Metadata & SQL Assistant", "Warehouse & Tableau BI Explorer"])

with tab_rag:
    example_questions = [
        "Which table tracks net order revenue and how are duplicate billing rows filtered?",
        "What is our Gross-to-Net (GTN) discount percentage by therapeutic area?",
        "Which records were quarantined in audit_dq_rejections?",
        "How does carrier OTIF shipment rate perform across cold-chain deliveries?",
        "How is SCD Type 2 tracked on dim_customer?",
    ]

    st.subheader("Ask a Data Dictionary or SQL Question")
    selected_example = st.selectbox("Quick Example Prompts", ["(Custom question)"] + example_questions)
    default_q = "" if selected_example == "(Custom question)" else selected_example
    user_query = st.text_input(
        "Natural Language Question",
        value=default_q or example_questions[0],
        placeholder="Ask about tables, columns, deduplication rules, KPIs, or request a SQL query...",
    )

    if user_query:
        assistant = get_assistant()
        response = assistant.answer_and_generate_sql(
            user_query,
            db_path=DB_PATH if DB_PATH.exists() else None,
            top_k=top_k,
            execute_sql=DB_PATH.exists(),
        )

        st.markdown("### Answer")
        st.markdown(response["explanation"])
        st.caption(f"Generator Mode: `{response['generator_mode']}`")

        col_sql, col_cit = st.columns([3, 2])
        with col_sql:
            st.markdown("### Generated & Validated SQL")
            edited_sql = st.text_area("SQL Editor (DuckDB / Snowflake)", value=response["sql"], height=210)
            if DB_PATH.exists():
                val_res = assistant.validate_and_execute_sql(edited_sql, DB_PATH, execute=True)
                if val_res["validated"]:
                    st.success("SQL validated against DuckDB star schema (`EXPLAIN` passed).")
                    if val_res["rows"]:
                        st.dataframe(pd.DataFrame(val_res["rows"]), use_container_width=True)
                else:
                    st.error(f"SQL Validation Error: {val_res['error']}")

        with col_cit:
            st.markdown("### Retrieved Schema Citations")
            for cit in response["citations"]:
                with st.expander(f"{cit['section']} (score: {cit['score']:.3f})"):
                    st.caption(f"Source: `{cit['source_file']}` | Type: `{cit['chunk_type']}`")
                    st.code(cit["content"], language="sql" if cit["chunk_type"] == "ddl" else "yaml")

with tab_bi:
    if DB_PATH.exists():
        conn = duckdb.connect(str(DB_PATH), read_only=True)
        try:
            kpis = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_orders,
                    ROUND(SUM(net_order_revenue), 2) AS net_revenue,
                    ROUND(SUM(rebate_discount) * 100.0 / NULLIF(SUM(gross_amount), 0), 2) AS gtn_pct,
                    ROUND(SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS otif_pct
                FROM analytics_dw.fact_commercial_orders;
                """
            ).fetchone()
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Orders Loaded", f"{kpis[0]:,}")
            m2.metric("Net Order Revenue", f"${kpis[1]:,.2f}")
            m3.metric("GTN Discount %", f"{kpis[2]:.2f}%")
            m4.metric("OTIF Rate", f"{kpis[3]:.2f}%")

            st.markdown("### ELT Audit Runs (`audit.audit_elt_runs`)")
            runs_df = conn.execute(
                "SELECT run_id, status, orders_raw_count, orders_loaded_count, dq_rejected_count, dedup_dropped_count, fk_integrity_passed FROM audit.audit_elt_runs ORDER BY started_at DESC LIMIT 5;"
            ).df()
            st.dataframe(runs_df, use_container_width=True)

            st.markdown("### Data Quality Quarantine (`audit.audit_dq_rejections`)")
            dq_df = conn.execute(
                "SELECT source_table, business_key, rejection_reason, rejected_at FROM audit.audit_dq_rejections LIMIT 25;"
            ).df()
            st.dataframe(dq_df, use_container_width=True)
        finally:
            conn.close()

    if BI_CSV_PATH.exists():
        st.markdown("### Tableau Orders Mart (`tableau_orders_mart.csv`)")
        mart_df = pd.read_csv(BI_CSV_PATH)
        st.dataframe(mart_df.head(25), use_container_width=True)
        st.download_button(
            "Download Tableau Orders Mart CSV",
            data=BI_CSV_PATH.read_bytes(),
            file_name="tableau_orders_mart.csv",
            mime="text/csv",
        )
