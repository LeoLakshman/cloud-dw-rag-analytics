"""End-to-end orchestrator: Cloud Ingestion -> DuckDB Star-Schema ELT -> Tableau Export -> RAG Index."""

from __future__ import annotations

import argparse
from typing import Any

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from ingestion.cloud_loader import CloudIngestionPipeline
from rag_assistant.indexer import MetadataIndexer
from warehouse.transform_elt import ELTWarehouseRunner

console = Console()


def run_full_pipeline(*, local_mode: bool = True, num_orders: int = 200) -> dict[str, Any]:
    """Execute ingestion, ELT warehouse transformation, BI export, and RAG indexing."""
    ingestion = CloudIngestionPipeline(local_mode=local_mode)
    ingest_result = ingestion.run(regenerate_raw=True, num_orders=num_orders)

    elt = ELTWarehouseRunner()
    elt_result = elt.run()

    indexer = MetadataIndexer()
    rag_meta = indexer.build_index()

    return {
        "ingestion": ingest_result,
        "warehouse": elt_result,
        "rag_index": rag_meta,
    }


def render_summary(summary: dict[str, Any]) -> None:
    """Display Rich summary of ingestion, DQ reconciliation, FK integrity, and RAG index."""
    wh = summary["warehouse"]
    table = Table(title="Cloud ELT & Star-Schema Reconciliation", header_style="bold cyan")
    table.add_column("Source Table")
    table.add_column("Raw Rows", justify="right")
    table.add_column("DQ Rejected", justify="right")
    table.add_column("Dedup Dropped", justify="right")
    table.add_column("Staged Rows", justify="right")

    for src, counts in wh["reconciliation"].items():
        table.add_row(
            src,
            str(counts["raw_count"]),
            str(counts["dq_rejected"]),
            str(counts["dedup_dropped"]),
            str(counts["staged_count"]),
        )
    console.print(table)

    fk = wh["fk_integrity"]
    bi = wh["bi_exports"]
    rag = summary["rag_index"]
    lines = [
        f"ELT Run ID: [bold]{wh['run_id']}[/bold] | Status: [green]{wh['status']}[/green]",
        f"Fact Orders Loaded: [bold]{wh['fact_orders_count']}[/bold] | FK Integrity Passed: [green]{fk['passed']}[/green]",
        f"Schema Drift Detected: {wh['schema_drift_detected']}",
        f"Tableau Export: [cyan]{bi['csv_path']}[/cyan] ({bi['row_count']} rows) + [cyan]{bi['tds_path']}[/cyan]",
        f"RAG Metadata Index: {rag['chunk_count']} chunks (backend={rag['backend']})",
    ]
    console.print(Panel("\n".join(lines), title="Pipeline Summary", border_style="blue"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run end-to-end Cloud DW + RAG Analytics pipeline.")
    parser.add_argument("--local-mode", action="store_true", default=True, help="Simulate S3 & ADLS Gen2 locally.")
    parser.add_argument("--live-cloud", action="store_true", help="Use live AWS S3 and Azure ADLS Gen2 credentials.")
    parser.add_argument("--num-orders", type=int, default=200, help="Number of synthetic orders to generate.")
    args = parser.parse_args(argv)

    use_local = not args.live_cloud
    summary = run_full_pipeline(local_mode=use_local, num_orders=args.num_orders)
    render_summary(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
