"""Unit tests for synthetic enterprise dataset generation and multi-cloud connectors."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from types import SimpleNamespace

from ingestion.cloud_loader import (
    AWSS3Connector,
    AzureADLSConnector,
    CloudIngestionPipeline,
)
from ingestion.data_generator import generate_enterprise_datasets


def test_generate_enterprise_datasets_injects_dq_edge_cases(tmp_path: Path):
    info = generate_enterprise_datasets(tmp_path, num_orders=50, seed=42)
    counts = info["row_counts"]

    assert set(counts.keys()) == {"customers.csv", "products.csv", "orders.csv", "billing.csv", "shipments.csv"}

    with (tmp_path / "orders.csv").open("r", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert "legacy_promo_flag" in (reader.fieldnames or [])
        order_rows = list(reader)

    # Expect 50 base + 1 duplicate + 1 null order_id + 1 null customer_id + 1 negative qty = 54
    assert len(order_rows) == 54
    assert any(r["order_id"] == "" for r in order_rows)
    assert any(r["customer_id"] == "" for r in order_rows)
    assert any(int(r["quantity"]) < 0 for r in order_rows)

    with (tmp_path / "billing.csv").open("r", encoding="utf-8") as handle:
        billing_rows = list(csv.DictReader(handle))
    # 50 base + 5 revisions (every 10th) + 1 null order_id = 56
    assert len(billing_rows) == 56


def test_local_mode_ingestion_stages_s3_and_adls(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    s3_dir = tmp_path / "s3_landing"
    adls_dir = tmp_path / "adls_landing"

    pipeline = CloudIngestionPipeline(
        raw_dir=raw_dir,
        local_mode=True,
        local_s3_dir=s3_dir,
        local_adls_dir=adls_dir,
    )
    manifest = pipeline.run(regenerate_raw=True, num_orders=40)

    assert manifest["local_mode"] is True
    assert len(manifest["files"]) == 5
    assert (s3_dir / "landing_manifest.json").exists()

    s3_objects = pipeline.s3.list_objects("raw/pharma_commercial")
    adls_objects = pipeline.adls.list_objects("raw/pharma_commercial")
    assert len(s3_objects) == 5
    assert len(adls_objects) == 5

    downloaded = pipeline.s3.download_file("raw/pharma_commercial/orders.csv", tmp_path / "dl" / "orders.csv")
    assert downloaded.exists()


def test_aws_s3_and_azure_adls_connectors_mocked(tmp_path: Path):
    sample_file = tmp_path / "sample.csv"
    sample_file.write_text("id,val\n1,10\n", encoding="utf-8")

    # Mock boto3 S3 client
    uploaded_s3 = []
    mock_s3_client = SimpleNamespace(
        upload_file=lambda src, bucket, key: uploaded_s3.append((src, bucket, key)),
        download_file=lambda bucket, key, dst: Path(dst).write_text("id,val\n1,10\n", encoding="utf-8"),
        list_objects_v2=lambda Bucket, Prefix: {"Contents": [{"Key": f"{Prefix}sample.csv"}]},
    )
    s3 = AWSS3Connector(bucket_name="my-bucket", client=mock_s3_client)
    uri = s3.upload_file(sample_file, "raw/sample.csv")
    assert uri == "s3://my-bucket/raw/sample.csv"
    assert s3.list_objects("raw/") == ["raw/sample.csv"]
    dl_s3 = s3.download_file("raw/sample.csv", tmp_path / "out_s3.csv")
    assert dl_s3.exists()

    # Mock Azure DataLakeServiceClient
    uploaded_adls = []

    class FakeFileClient:
        def upload_data(self, data, overwrite=True):
            uploaded_adls.append((len(data), overwrite))

        def download_file(self):
            return SimpleNamespace(readall=lambda: b"id,val\n1,10\n")

    class FakeFSClient:
        def get_file_client(self, key):
            return FakeFileClient()

        def get_paths(self, path=""):
            return [SimpleNamespace(name="raw/sample.csv", is_directory=False)]

    mock_adls_svc = SimpleNamespace(get_file_system_client=lambda file_system: FakeFSClient())
    adls = AzureADLSConnector(account_name="acct", file_system="fs", service_client=mock_adls_svc)
    adls_uri = adls.upload_file(sample_file, "raw/sample.csv")
    assert adls_uri == "abfss://fs@acct.dfs.core.windows.net/raw/sample.csv"
    assert uploaded_adls == [(len(b"id,val\n1,10\n"), True)]
    assert adls.list_objects("raw") == ["raw/sample.csv"]
    dl_adls = adls.download_file("raw/sample.csv", tmp_path / "out_adls.csv")
    assert dl_adls.exists()
