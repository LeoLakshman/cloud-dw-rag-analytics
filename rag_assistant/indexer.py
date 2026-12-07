"""Metadata chunker and embedding/TF-IDF indexer for DDL, data dictionary, and ELT rules."""

from __future__ import annotations

import json
import pickle
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import numpy as np
import yaml
from sklearn.feature_extraction.text import TfidfVectorizer


@dataclass
class DocumentChunk:
    """Single searchable metadata chunk from DDL, data dictionary, or ELT pipeline."""

    chunk_id: str
    source_file: str
    section: str
    chunk_type: str
    content: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DocumentChunk":
        return cls(**data)


class MetadataIndexer:
    """Chunks warehouse metadata and builds a persistent vector/TF-IDF index."""

    def __init__(
        self,
        ddl_path: str | Path = "warehouse/snowflake_ddl.sql",
        dictionary_path: str | Path = "docs/data_dictionary.yaml",
        elt_path: str | Path = "warehouse/transform_elt.py",
        index_dir: str | Path = "data/rag_index",
        backend: str = "tfidf",
    ) -> None:
        self.ddl_path = Path(ddl_path)
        self.dictionary_path = Path(dictionary_path)
        self.elt_path = Path(elt_path)
        self.index_dir = Path(index_dir)
        self.backend = backend

    def collect_chunks(self) -> list[DocumentChunk]:
        """Parse Snowflake DDL, YAML data dictionary, and ELT transformation docs into chunks."""
        chunks: list[DocumentChunk] = []
        chunks.extend(self._chunk_ddl())
        chunks.extend(self._chunk_data_dictionary())
        chunks.extend(self._chunk_elt_rules())
        return chunks

    def _chunk_ddl(self) -> list[DocumentChunk]:
        if not self.ddl_path.exists():
            return []

        sql_text = self.ddl_path.read_text(encoding="utf-8")
        pattern = re.compile(
            r"(CREATE\s+OR\s+REPLACE\s+(?:TABLE|VIEW|STAGE|FILE\s+FORMAT)\s+[\w.]+[\s\S]*?;)",
            re.IGNORECASE,
        )
        chunks: list[DocumentChunk] = []
        for idx, match in enumerate(pattern.finditer(sql_text)):
            stmt = match.group(1).strip()
            header_match = re.match(
                r"CREATE\s+OR\s+REPLACE\s+(?:TABLE|VIEW|STAGE|FILE\s+FORMAT)\s+([\w.]+)",
                stmt,
                re.IGNORECASE,
            )
            obj_name = header_match.group(1) if header_match else f"ddl_object_{idx}"
            chunks.append(
                DocumentChunk(
                    chunk_id=f"ddl:{obj_name.lower()}",
                    source_file=str(self.ddl_path),
                    section=f"Snowflake DDL - {obj_name}",
                    chunk_type="ddl",
                    content=f"Snowflake DDL Definition for {obj_name}:\n{stmt}",
                )
            )
        return chunks

    def _chunk_data_dictionary(self) -> list[DocumentChunk]:
        if not self.dictionary_path.exists():
            return []

        data = yaml.safe_load(self.dictionary_path.read_text(encoding="utf-8")) or {}
        chunks: list[DocumentChunk] = []

        for table_name, meta in (data.get("tables") or {}).items():
            cols_text = "\n".join(
                f"  - {col}: {desc}" for col, desc in (meta.get("columns") or {}).items()
            )
            lines = [
                f"Table: {table_name}",
                f"Grain: {meta.get('grain', '')}",
                f"Cluster By: {meta.get('cluster_by', 'N/A')}",
                f"SCD Type: {meta.get('scd_type', 'N/A')}",
                f"Description: {meta.get('description', '').strip()}",
            ]
            if cols_text:
                lines.append("Columns:\n" + cols_text)
            chunks.append(
                DocumentChunk(
                    chunk_id=f"dict:table:{table_name}",
                    source_file=str(self.dictionary_path),
                    section=f"Data Dictionary - {table_name}",
                    chunk_type="data_dictionary",
                    content="\n".join(lines),
                )
            )

        for rule_key, rule_meta in (data.get("elt_rules") or {}).items():
            chunks.append(
                DocumentChunk(
                    chunk_id=f"dict:rule:{rule_key}",
                    source_file=str(self.dictionary_path),
                    section=f"ELT Rule - {rule_meta.get('title', rule_key)}",
                    chunk_type="elt_rule",
                    content=(
                        f"ELT Rule ({rule_meta.get('title', rule_key)}):\n"
                        f"{rule_meta.get('rule', '').strip()}"
                    ),
                )
            )

        for kpi_key, kpi_meta in (data.get("kpis") or {}).items():
            chunks.append(
                DocumentChunk(
                    chunk_id=f"dict:kpi:{kpi_key}",
                    source_file=str(self.dictionary_path),
                    section=f"KPI - {kpi_meta.get('name', kpi_key)}",
                    chunk_type="kpi",
                    content=(
                        f"KPI: {kpi_meta.get('name', kpi_key)}\n"
                        f"Source Table: {kpi_meta.get('table', '')}\n"
                        f"SQL Formula: {kpi_meta.get('formula', '')}\n"
                        f"Definition: {kpi_meta.get('description', '')}"
                    ),
                )
            )
        return chunks

    def _chunk_elt_rules(self) -> list[DocumentChunk]:
        if not self.elt_path.exists():
            return []

        py_text = self.elt_path.read_text(encoding="utf-8")
        chunks: list[DocumentChunk] = []

        # Extract top-level module docstring describing transformation rules
        doc_match = re.match(r'\s*"""([\s\S]*?)"""', py_text)
        if doc_match:
            chunks.append(
                DocumentChunk(
                    chunk_id="elt:module_rules",
                    source_file=str(self.elt_path),
                    section="ELT Runner Transformation & DQ Rules",
                    chunk_type="elt_rule",
                    content=doc_match.group(1).strip(),
                )
            )

        # Extract DuckDB QUALIFY deduplication snippets
        qualify_blocks = re.findall(
            r"(CREATE\s+OR\s+REPLACE\s+TABLE\s+staging\.stg_\w+[\s\S]*?QUALIFY[\s\S]*?;)",
            py_text,
            re.IGNORECASE,
        )
        for idx, block in enumerate(qualify_blocks):
            name_match = re.search(r"staging\.(stg_\w+)", block, re.IGNORECASE)
            stg_name = name_match.group(1) if name_match else f"stg_{idx}"
            chunks.append(
                DocumentChunk(
                    chunk_id=f"elt:staging:{stg_name}",
                    source_file=str(self.elt_path),
                    section=f"ELT Staging SQL - {stg_name}",
                    chunk_type="elt_rule",
                    content=f"DuckDB/Snowflake Staging Deduplication SQL for {stg_name}:\n{block.strip()}",
                )
            )
        return chunks

    def build_index(self) -> dict[str, Any]:
        """Vectorize all collected chunks and persist artifacts to index_dir."""
        chunks = self.collect_chunks()
        if not chunks:
            raise ValueError("No metadata chunks collected to build RAG index.")

        self.index_dir.mkdir(parents=True, exist_ok=True)
        texts = [f"{c.section}\n{c.content}" for c in chunks]

        active_backend = self.backend
        if active_backend == "sentence-transformers":
            try:
                from sentence_transformers import SentenceTransformer

                model = SentenceTransformer("all-MiniLM-L6-v2")
                embeddings = model.encode(texts, normalize_embeddings=True)
                np.save(self.index_dir / "embeddings.npy", embeddings)
            except Exception:  # noqa: BLE001
                active_backend = "tfidf"

        if active_backend == "tfidf":
            vectorizer = TfidfVectorizer(ngram_range=(1, 2), stop_words="english")
            matrix = vectorizer.fit_transform(texts)
            with (self.index_dir / "tfidf_vectorizer.pkl").open("wb") as handle:
                pickle.dump({"vectorizer": vectorizer, "matrix": matrix}, handle)

        chunks_payload = [c.to_dict() for c in chunks]
        (self.index_dir / "chunks.json").write_text(json.dumps(chunks_payload, indent=2), encoding="utf-8")
        meta = {"backend": active_backend, "chunk_count": len(chunks)}
        (self.index_dir / "index_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        return meta
