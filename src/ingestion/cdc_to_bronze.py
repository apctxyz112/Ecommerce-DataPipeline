"""Incremental Batch & CDC Ingestion: `data_batches/` -> Bronze (Delta Lake).

Tracks processed batch folders in `state/watermarks.json` so each run only
ingests newly added or generated batches.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

from src.config import (
    BATCHES_DIR,
    BRONZE_DIR,
    DELTA_STORAGE_OPTIONS,
    OLTP_TABLES,
    STATE_DIR,
    WATERMARK_FILE,
)


def load_watermarks(watermark_path: Path = WATERMARK_FILE) -> dict:
    if watermark_path.exists():
        return json.loads(watermark_path.read_text(encoding="utf-8"))
    return {"processed_batches": [], "silver_bronze_versions": {}}


def save_watermarks(state: dict, watermark_path: Path = WATERMARK_FILE) -> None:
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    watermark_path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def ingest_batches_dir_to_bronze(
    batches_dir: Path = BATCHES_DIR,
    bronze_dir: Path = BRONZE_DIR,
    watermark_path: Path = WATERMARK_FILE,
) -> dict[str, dict[str, int]]:
    """Ingest any unprocessed `batch_*` folders from `data_batches/` into Bronze Delta."""
    if not batches_dir.exists():
        return {}

    STATE_DIR.mkdir(parents=True, exist_ok=True)
    bronze_dir.mkdir(parents=True, exist_ok=True)

    state = load_watermarks(watermark_path)
    processed: list[str] = state.setdefault("processed_batches", [])
    results: dict[str, dict[str, int]] = {}

    batch_folders = sorted(
        p for p in batches_dir.iterdir() if p.is_dir() and p.name.startswith("batch_")
    )
    ingested_at = datetime.now(timezone.utc).isoformat()

    for folder in batch_folders:
        if folder.name in processed:
            continue

        batch_counts: dict[str, int] = {}
        for table in OLTP_TABLES:
            csv_file = folder / f"{table}.csv"
            if not csv_file.exists():
                continue

            df = pd.read_csv(csv_file, dtype=str, keep_default_na=False)
            if df.empty:
                batch_counts[table] = 0
                continue

            df["_ingested_at"] = ingested_at
            df["_batch_id"] = folder.name
            df["_source_system"] = "olist_batch_csv"

            arrow_table = pa.Table.from_pandas(df, preserve_index=False)
            target_path = bronze_dir / table
            mode = "append" if target_path.exists() else "overwrite"
            write_deltalake(
                str(target_path),
                arrow_table,
                mode=mode,
                schema_mode="merge" if mode == "append" else "overwrite",
                storage_options=DELTA_STORAGE_OPTIONS,
            )
            batch_counts[table] = len(df)

        processed.append(folder.name)
        results[folder.name] = batch_counts

    save_watermarks(state, watermark_path)
    return results
