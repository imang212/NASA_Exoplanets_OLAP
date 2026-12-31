"""Incremental dlt ingestion pipeline for the NASA Exoplanets OLAP warehouse.
Loads NASA Exoplanet Archive tables (`pscomppars` and `ps` publication dates)
into DuckDB using `merge` write disposition for idempotent updates.
Supports two modes:
- `tap` (default): fetches live CSV streams from the NASA TAP API.
- `csv`: loads local CSV files (used for fast, offline CI and tests).
"""
from __future__ import annotations

import argparse
import csv
import io
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dlt
import requests

NASA_TAP_URL = "https://exoplanetarchive.ipac.caltech.edu/TAP/sync"
DEFAULT_DB_PATH = Path("data/warehouse/exoplanets_olap.duckdb")
DEFAULT_DATASET_NAME = "raw_nasa"
PIPELINE_NAME = "nasa_exoplanets_ingest"

NASA_PSCOMPPARS_QUERY = """
SELECT pl_name, hostname, sy_snum, sy_pnum, discoverymethod, disc_year, disc_facility,
    pl_orbper, pl_orbsmax, pl_rade, pl_bmasse, pl_orbeccen, pl_insol, pl_eqt, st_spectype,
    st_teff, st_rad, st_mass, sy_dist, sy_vmag, sy_gaiamag
FROM pscomppars
"""

NASA_PS_DATES_QUERY = """
SELECT pl_name, pl_pubdate, releasedate
FROM ps
WHERE default_flag = 1
"""

PSCOMPPARS_INT_FIELDS = ("sy_snum", "sy_pnum", "disc_year")
PSCOMPPARS_FLOAT_FIELDS = (
    "pl_orbper",
    "pl_orbsmax",
    "pl_rade",
    "pl_bmasse",
    "pl_orbeccen",
    "pl_insol",
    "pl_eqt",
    "st_teff",
    "st_rad",
    "st_mass",
    "sy_dist",
    "sy_vmag",
    "sy_gaiamag",
)


def _clean_str(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped if stripped != "" else None


def _clean_int(value: str | None) -> int | None:
    cleaned = _clean_str(value)
    if cleaned is None:
        return None
    try:
        return int(float(cleaned))
    except ValueError:
        return None


def _clean_float(value: str | None) -> float | None:
    cleaned = _clean_str(value)
    if cleaned is None:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _normalize_pscomppars_row(row: dict[str, str | None]) -> dict[str, Any]:
    record: dict[str, Any] = {k: _clean_str(v) for k, v in row.items()}
    for col in PSCOMPPARS_INT_FIELDS:
        if col in record:
            record[col] = _clean_int(record[col])
    for col in PSCOMPPARS_FLOAT_FIELDS:
        if col in record:
            record[col] = _clean_float(record[col])
    return record


def _normalize_ps_dates_row(row: dict[str, str | None]) -> dict[str, Any]:
    return {
        "pl_name": _clean_str(row.get("pl_name")),
        "pl_pubdate": _clean_str(row.get("pl_pubdate")),
        "releasedate": _clean_str(row.get("releasedate")),
    }


def _iter_tap_csv(query: str, timeout: int = 120) -> Iterator[dict[str, str]]:
    response = requests.get(
        NASA_TAP_URL,
        params={"query": " ".join(query.split()), "format": "csv"},
        timeout=timeout,
    )
    response.raise_for_status()
    reader = csv.DictReader(io.StringIO(response.text))
    yield from reader


def _iter_local_csv(path: Path) -> Iterator[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        yield from reader


@dlt.resource(
    name="pscomppars",
    primary_key="pl_name",
    write_disposition="merge",
    columns={
        "pl_name": {"data_type": "text", "nullable": False},
        "hostname": {"data_type": "text"},
        "sy_snum": {"data_type": "bigint"},
        "sy_pnum": {"data_type": "bigint"},
        "discoverymethod": {"data_type": "text"},
        "disc_year": {"data_type": "bigint"},
        "disc_facility": {"data_type": "text"},
        "pl_orbper": {"data_type": "double"},
        "pl_orbsmax": {"data_type": "double"},
        "pl_rade": {"data_type": "double"},
        "pl_bmasse": {"data_type": "double"},
        "pl_orbeccen": {"data_type": "double"},
        "pl_insol": {"data_type": "double"},
        "pl_eqt": {"data_type": "double"},
        "st_spectype": {"data_type": "text"},
        "st_teff": {"data_type": "double"},
        "st_rad": {"data_type": "double"},
        "st_mass": {"data_type": "double"},
        "sy_dist": {"data_type": "double"},
        "sy_vmag": {"data_type": "double"},
        "sy_gaiamag": {"data_type": "double"},
    },
)
def pscomppars_resource(
    source: str = "tap",
    csv_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    rows = (
        _iter_local_csv(csv_path)
        if source == "csv" and csv_path is not None
        else _iter_tap_csv(NASA_PSCOMPPARS_QUERY)
    )
    for row in rows:
        record = _normalize_pscomppars_row(row)
        if record.get("pl_name") is not None:
            yield record


@dlt.resource(
    name="ps_dates",
    primary_key=["pl_name", "releasedate", "pl_pubdate"],
    write_disposition="merge",
    columns={
        "pl_name": {"data_type": "text", "nullable": False},
        "pl_pubdate": {"data_type": "text"},
        "releasedate": {"data_type": "text"},
    },
)
def ps_dates_resource(
    source: str = "tap",
    csv_path: Path | None = None,
) -> Iterator[dict[str, Any]]:
    rows = (
        _iter_local_csv(csv_path)
        if source == "csv" and csv_path is not None
        else _iter_tap_csv(NASA_PS_DATES_QUERY)
    )
    for row in rows:
        record = _normalize_ps_dates_row(row)
        if record.get("pl_name") is not None:
            yield record


@dlt.source(name="nasa_exoplanets")
def nasa_exoplanets_source(
    source: str = "tap",
    comp_path: Path | None = None,
    dates_path: Path | None = None,
):
    return (
        pscomppars_resource(source=source, csv_path=comp_path),
        ps_dates_resource(source=source, csv_path=dates_path),
    )


def run_ingest(
    db_path: Path | None = None,
    source: str = "tap",
    comp_path: Path | None = None,
    dates_path: Path | None = None,
    dataset_name: str = DEFAULT_DATASET_NAME,
    pipelines_dir: Path | None = None,
) -> dlt.common.pipeline.LoadInfo:
    """Run the dlt incremental merge pipeline into DuckDB."""
    target_db = Path(db_path or os.environ.get("DUCKDB_PATH", DEFAULT_DB_PATH))
    target_db.parent.mkdir(parents=True, exist_ok=True)

    if source == "csv":
        if comp_path is None or dates_path is None:
            raise ValueError("Both --comp-path and --dates-path are required when --source csv.")
        for path in (comp_path, dates_path):
            if not Path(path).exists():
                raise FileNotFoundError(f"CSV input not found: {path}")

    pipeline_kwargs: dict[str, Any] = {
        "pipeline_name": PIPELINE_NAME,
        "destination": dlt.destinations.duckdb(str(target_db)),
        "dataset_name": dataset_name,
    }
    if pipelines_dir is not None:
        pipeline_kwargs["pipelines_dir"] = str(pipelines_dir)

    pipeline = dlt.pipeline(**pipeline_kwargs)
    load_info = pipeline.run(
        nasa_exoplanets_source(
            source=source,
            comp_path=Path(comp_path) if comp_path else None,
            dates_path=Path(dates_path) if dates_path else None,
        )
    )
    print(load_info)
    return load_info


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load NASA Exoplanet Archive data into DuckDB via dlt (incremental merge)."
    )
    parser.add_argument(
        "--source",
        choices=("tap", "csv"),
        default="tap",
        help="Ingestion source: live NASA TAP API ('tap') or local CSV files ('csv').",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=None,
        help="Target DuckDB database path (defaults to DUCKDB_PATH env var or data/warehouse/exoplanets_olap.duckdb).",
    )
    parser.add_argument(
        "--comp-path",
        type=Path,
        default=None,
        help="Path to local pscomppars CSV file (when --source csv).",
    )
    parser.add_argument(
        "--dates-path",
        type=Path,
        default=None,
        help="Path to local ps_dates CSV file (when --source csv).",
    )
    parser.add_argument(
        "--dataset-name",
        default=DEFAULT_DATASET_NAME,
        help=f"Target DuckDB schema for raw dlt tables (default: {DEFAULT_DATASET_NAME}).",
    )
    args = parser.parse_args()
    run_ingest(
        db_path=args.db_path,
        source=args.source,
        comp_path=args.comp_path,
        dates_path=args.dates_path,
        dataset_name=args.dataset_name,
    )

if __name__ == "__main__":
    main()
