"""Multi-cloud storage connectors (AWS S3, Azure ADLS Gen2) with --local-mode simulation."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
from azure.storage.filedatalake import DataLakeServiceClient

from ingestion.data_generator import generate_enterprise_datasets


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class StorageConnector(ABC):
    """Abstract cloud landing zone connector for raw ingestion files."""

    provider_name: str

    @abstractmethod
    def upload_file(self, local_path: Path, remote_key: str) -> str:
        """Upload a local file to the cloud landing zone and return its URI."""

    @abstractmethod
    def download_file(self, remote_key: str, dest_path: Path) -> Path:
        """Download a staged object from the landing zone to a local path."""

    @abstractmethod
    def list_objects(self, prefix: str = "") -> list[str]:
        """List available object keys under a prefix."""


class AWSS3Connector(StorageConnector):
    """AWS S3 connector powered by boto3."""

    provider_name = "aws_s3"

    def __init__(self, bucket_name: str, region: str = "us-east-1", client: Any | None = None) -> None:
        self.bucket_name = bucket_name
        self.region = region
        self.client = client or boto3.client("s3", region_name=region)

    def upload_file(self, local_path: Path, remote_key: str) -> str:
        self.client.upload_file(str(local_path), self.bucket_name, remote_key)
        return f"s3://{self.bucket_name}/{remote_key}"

    def download_file(self, remote_key: str, dest_path: Path) -> Path:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket_name, remote_key, str(dest_path))
        return dest_path

    def list_objects(self, prefix: str = "") -> list[str]:
        response = self.client.list_objects_v2(Bucket=self.bucket_name, Prefix=prefix)
        return [item["Key"] for item in response.get("Contents", [])]


class AzureADLSConnector(StorageConnector):
    """Azure Data Lake Storage Gen2 connector powered by azure-storage-file-datalake."""

    provider_name = "azure_adls_gen2"

    def __init__(
        self,
        account_name: str,
        file_system: str,
        account_key: str | None = None,
        service_client: DataLakeServiceClient | None = None,
    ) -> None:
        self.account_name = account_name
        self.file_system = file_system
        if service_client is not None:
            self.service_client = service_client
        else:
            account_url = f"https://{account_name}.dfs.core.windows.net"
            self.service_client = DataLakeServiceClient(account_url=account_url, credential=account_key)
        self.fs_client = self.service_client.get_file_system_client(file_system=file_system)

    def upload_file(self, local_path: Path, remote_key: str) -> str:
        file_client = self.fs_client.get_file_client(remote_key)
        data = local_path.read_bytes()
        file_client.upload_data(data, overwrite=True)
        return f"abfss://{self.file_system}@{self.account_name}.dfs.core.windows.net/{remote_key}"

    def download_file(self, remote_key: str, dest_path: Path) -> Path:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        file_client = self.fs_client.get_file_client(remote_key)
        downloaded = file_client.download_file().readall()
        dest_path.write_bytes(downloaded)
        return dest_path

    def list_objects(self, prefix: str = "") -> list[str]:
        paths = self.fs_client.get_paths(path=prefix)
        return [p.name for p in paths if not getattr(p, "is_directory", False)]


class LocalLandingConnector(StorageConnector):
    """Local filesystem connector simulating AWS S3 or Azure ADLS Gen2 landing zones."""

    def __init__(self, root_dir: str | Path, simulated_provider: str = "local_s3") -> None:
        self.root_dir = Path(root_dir)
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.provider_name = simulated_provider

    def upload_file(self, local_path: Path, remote_key: str) -> str:
        target = self.root_dir / remote_key
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(local_path, target)
        scheme = "s3://local-sim" if "s3" in self.provider_name else "abfss://local-sim"
        return f"{scheme}/{remote_key}"

    def download_file(self, remote_key: str, dest_path: Path) -> Path:
        source = self.root_dir / remote_key
        if not source.exists():
            raise FileNotFoundError(f"Simulated landing object not found: {source}")
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, dest_path)
        return dest_path

    def list_objects(self, prefix: str = "") -> list[str]:
        base = self.root_dir / prefix if prefix else self.root_dir
        if not base.exists():
            return []
        return sorted(
            str(p.relative_to(self.root_dir))
            for p in base.rglob("*")
            if p.is_file() and p.name != "landing_manifest.json" and not p.name.startswith(".")
        )


class CloudIngestionPipeline:
    """Coordinates raw dataset generation and multi-cloud landing zone ingestion."""

    def __init__(
        self,
        raw_dir: str | Path = "data/raw",
        *,
        local_mode: bool = True,
        s3_connector: StorageConnector | None = None,
        adls_connector: StorageConnector | None = None,
        local_s3_dir: str | Path = "data/lake/s3_landing",
        local_adls_dir: str | Path = "data/lake/adls_landing",
    ) -> None:
        self.raw_dir = Path(raw_dir)
        self.local_mode = local_mode
        self.local_s3_dir = Path(local_s3_dir)
        self.local_adls_dir = Path(local_adls_dir)

        if local_mode:
            self.s3 = s3_connector or LocalLandingConnector(self.local_s3_dir, "local_s3")
            self.adls = adls_connector or LocalLandingConnector(self.local_adls_dir, "local_adls_gen2")
        else:
            bucket = os.getenv("S3_BUCKET_NAME", "")
            acct = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "")
            acct_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "")
            fs = os.getenv("ADLS_FILE_SYSTEM", "commercial-raw")
            if not bucket or not acct:
                raise ValueError(
                    "Live cloud mode requires S3_BUCKET_NAME and AZURE_STORAGE_ACCOUNT_NAME "
                    "(or pass --local-mode)."
                )
            self.s3 = s3_connector or AWSS3Connector(bucket_name=bucket)
            self.adls = adls_connector or AzureADLSConnector(
                account_name=acct, file_system=fs, account_key=acct_key
            )

    def run(self, *, regenerate_raw: bool = True, num_orders: int = 200) -> dict[str, Any]:
        """Generate raw CSVs (if needed) and land them into S3 and ADLS Gen2 zones."""
        gen_info = None
        if regenerate_raw or not (self.raw_dir / "orders.csv").exists():
            gen_info = generate_enterprise_datasets(self.raw_dir, num_orders=num_orders)

        csv_files = sorted(self.raw_dir.glob("*.csv"))
        uploaded_records: list[dict[str, Any]] = []
        prefix = "raw/pharma_commercial"

        for csv_path in csv_files:
            remote_key = f"{prefix}/{csv_path.name}"
            s3_uri = self.s3.upload_file(csv_path, remote_key)
            adls_uri = self.adls.upload_file(csv_path, remote_key)
            uploaded_records.append(
                {
                    "filename": csv_path.name,
                    "bytes": csv_path.stat().st_size,
                    "sha256": _sha256_file(csv_path),
                    "s3_uri": s3_uri,
                    "adls_uri": adls_uri,
                }
            )

        manifest = {
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "local_mode": self.local_mode,
            "files": uploaded_records,
            "generation_info": gen_info,
        }

        if self.local_mode:
            manifest_path = self.local_s3_dir / "landing_manifest.json"
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        return manifest


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Multi-cloud raw pharma data ingestion loader.")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--local-mode", action="store_true", default=True)
    parser.add_argument("--num-orders", type=int, default=200)
    args = parser.parse_args(argv)

    pipeline = CloudIngestionPipeline(raw_dir=args.raw_dir, local_mode=args.local_mode)
    result = pipeline.run(regenerate_raw=True, num_orders=args.num_orders)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
