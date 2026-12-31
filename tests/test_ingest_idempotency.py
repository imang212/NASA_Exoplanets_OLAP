"""Idempotency and merge-behavior tests for the dlt NASA ingestion pipeline."""
from __future__ import annotations

import csv
from pathlib import Path

import duckdb

from pipelines.nasa_ingest import DEFAULT_DATASET_NAME, run_ingest

FIXTURES_DIR = Path(__file__).parent / "fixtures"
COMP_FIXTURE = FIXTURES_DIR / "nasa_pscomppars_sample.csv"
DATES_FIXTURE = FIXTURES_DIR / "nasa_ps_dates_sample.csv"

def _count_csv_rows(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as fh:
        return sum(1 for _ in csv.DictReader(fh))

def _unique_date_keys(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as fh:
        return len(
            {
                (
                    (r.get("pl_name") or "").strip(),
                    (r.get("releasedate") or "").strip(),
                    (r.get("pl_pubdate") or "").strip(),
                )
                for r in csv.DictReader(fh)
            }
        )

def test_ingest_is_idempotent_across_repeated_runs(tmp_path: Path) -> None:
    db_path = tmp_path / "exoplanets_test.duckdb"
    pipelines_dir = tmp_path / "dlt_state"
    expected_planets = _count_csv_rows(COMP_FIXTURE)
    expected_dates = _unique_date_keys(DATES_FIXTURE)
    # First load
    run_ingest(
        db_path=db_path,
        source="csv",
        comp_path=COMP_FIXTURE,
        dates_path=DATES_FIXTURE,
        pipelines_dir=pipelines_dir,
    )
    con = duckdb.connect(str(db_path), read_only=True)
    comp_count_1 = con.execute(f"SELECT COUNT(*) FROM {DEFAULT_DATASET_NAME}.pscomppars").fetchone()[0]
    dates_count_1 = con.execute(f"SELECT COUNT(*) FROM {DEFAULT_DATASET_NAME}.ps_dates").fetchone()[0]
    con.close()
    assert comp_count_1 == expected_planets
    assert dates_count_1 == expected_dates
    # Second identical load must not create duplicates
    run_ingest(
        db_path=db_path,
        source="csv",
        comp_path=COMP_FIXTURE,
        dates_path=DATES_FIXTURE,
        pipelines_dir=pipelines_dir,
    )
    con = duckdb.connect(str(db_path), read_only=True)
    comp_count_2 = con.execute(f"SELECT COUNT(*) FROM {DEFAULT_DATASET_NAME}.pscomppars").fetchone()[0]
    dates_count_2 = con.execute(f"SELECT COUNT(*) FROM {DEFAULT_DATASET_NAME}.ps_dates").fetchone()[0]
    distinct_pl_names = con.execute(
        f"SELECT COUNT(DISTINCT pl_name) FROM {DEFAULT_DATASET_NAME}.pscomppars"
    ).fetchone()[0]
    con.close()
    assert comp_count_2 == comp_count_1
    assert distinct_pl_names == comp_count_2
    assert dates_count_2 == dates_count_1

def test_ingest_merges_updated_row_without_duplicating(tmp_path: Path) -> None:
    db_path = tmp_path / "exoplanets_merge.duckdb"
    pipelines_dir = tmp_path / "dlt_state"
    # Initial load
    run_ingest(
        db_path=db_path,
        source="csv",
        comp_path=COMP_FIXTURE,
        dates_path=DATES_FIXTURE,
        pipelines_dir=pipelines_dir,
    )
    # Modify one row in a temporary copy of the fixture
    with COMP_FIXTURE.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        fieldnames = reader.fieldnames
        rows = list(reader)
    target_name = rows[0]["pl_name"]
    rows[0]["disc_facility"] = "Updated Test Observatory"
    modified_comp = tmp_path / "nasa_pscomppars_modified.csv"
    with modified_comp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    # Second load should merge in place
    run_ingest(
        db_path=db_path,
        source="csv",
        comp_path=modified_comp,
        dates_path=DATES_FIXTURE,
        pipelines_dir=pipelines_dir,
    )
    con = duckdb.connect(str(db_path), read_only=True)
    total = con.execute(f"SELECT COUNT(*) FROM {DEFAULT_DATASET_NAME}.pscomppars").fetchone()[0]
    updated_facility = con.execute(
        f"SELECT disc_facility FROM {DEFAULT_DATASET_NAME}.pscomppars WHERE pl_name = ?",
        [target_name],
    ).fetchone()[0]
    con.close()
    assert total == len(rows)
    assert updated_facility == "Updated Test Observatory"