# Automated star-schema component/integrity tests and OLAP mart reconciliation tests
from __future__ import annotations
from pathlib import Path
import duckdb, pytest

WAREHOUSE_DIR = Path("data/warehouse")
FACT_PATH = WAREHOUSE_DIR / "facts" / "fact_exoplanets.parquet"
DIMS_DIR = WAREHOUSE_DIR / "dimensions"
MARTS_DIR = Path("data/marts")

# (fact_fk_column, dim_table_name, dim_pk_column)
RELATIONSHIPS = [
    ("planet_type_id", "dim_planet_type", "planet_type_id"),
    ("detection_method_id", "dim_detection_method", "detection_method_id"),
    ("facility_id", "dim_facility", "facility_id"),
    ("mass_category_id", "dim_mass_category", "mass_category_id"),
    ("distance_category_id", "dim_distance_category", "distance_category_id"),
    ("orbit_category_id", "dim_orbit_category", "orbit_category_id"),
    ("brightness_category_id", "dim_brightness_category", "brightness_category_id"),
    ("discovery_era_id", "dim_discovery_era", "discovery_era_id"),
    ("release_date_id", "dim_date", "date_id"),
]

# Banded lookup dimensions that must remain low-cardinality and carry sort_order
BANDED_DIMS = [
    ("dim_mass_category", "mass_category_id"),
    ("dim_distance_category", "distance_category_id"),
    ("dim_orbit_category", "orbit_category_id"),
    ("dim_brightness_category", "brightness_category_id"),
    ("dim_discovery_era", "discovery_era_id"),
]

@pytest.fixture(scope="module")
def con() -> duckdb.DuckDBPyConnection:
    assert FACT_PATH.exists(), (f"Missing {FACT_PATH}. Run `exoplanets-fetch && exoplanets-build` before pytest.")
    conn = duckdb.connect()
    conn.execute(f"CREATE VIEW fact_exoplanets AS SELECT * FROM '{FACT_PATH.as_posix()}';")
    for _, dim_name, _ in RELATIONSHIPS:
        dim_path = DIMS_DIR / f"{dim_name}.parquet"
        assert dim_path.exists(), f"Missing dimension file: {dim_path}"
        conn.execute(f"CREATE VIEW {dim_name} AS SELECT * FROM '{dim_path.as_posix()}';")
    yield conn
    conn.close()

def test_fact_table_grain_and_primary_key(con: duckdb.DuckDBPyConnection) -> None:
    total, distinct_ids, null_ids, null_names = con.execute("""
        SELECT
            COUNT(*),
            COUNT(DISTINCT planet_id),
            COUNT(*) FILTER (WHERE planet_id IS NULL),
            COUNT(*) FILTER (WHERE planet_name IS NULL)
        FROM fact_exoplanets
    """).fetchone()
    assert total > 0, "fact_exoplanets must not be empty"
    assert total == distinct_ids, "planet_id must be unique (1 row per planet grain)"
    assert null_ids == 0, "planet_id must never be NULL"
    assert null_names == 0, "planet_name must never be NULL"

@pytest.mark.parametrize("fk_col,dim_table,pk_col", RELATIONSHIPS)
def test_zero_null_and_zero_orphan_foreign_keys(con: duckdb.DuckDBPyConnection, fk_col: str, dim_table: str, pk_col: str) -> None:
    null_fks = con.execute(f"SELECT COUNT(*) FROM fact_exoplanets WHERE {fk_col} IS NULL").fetchone()[0]
    assert null_fks == 0, f"{fk_col} contains {null_fks} NULL values (should map to -1)"
    orphans = con.execute(f"""
        SELECT COUNT(*)
        FROM fact_exoplanets f
        LEFT JOIN {dim_table} d ON f.{fk_col} = d.{pk_col}
        WHERE d.{pk_col} IS NULL
    """).fetchone()[0]
    assert orphans == 0, f"{fk_col} -> {dim_table}.{pk_col} has {orphans} orphan rows"

@pytest.mark.parametrize("_,dim_table,pk_col", RELATIONSHIPS)
def test_dimension_pk_uniqueness_and_unknown_member(con: duckdb.DuckDBPyConnection, _: str, dim_table: str, pk_col: str) -> None:
    total, distinct_pks, null_pks, unknown_count = con.execute(f"""
        SELECT
            COUNT(*),
            COUNT(DISTINCT {pk_col}),
            COUNT(*) FILTER (WHERE {pk_col} IS NULL),
            COUNT(*) FILTER (WHERE {pk_col} = -1)
        FROM {dim_table}
    """).fetchone()
    assert total == distinct_pks, f"{dim_table}.{pk_col} contains duplicate keys"
    assert null_pks == 0, f"{dim_table}.{pk_col} contains NULL keys"
    assert unknown_count == 1, f"{dim_table} must contain exactly one Unknown (-1) member"

@pytest.mark.parametrize("dim_table,pk_col", BANDED_DIMS)
def test_banded_dimensions_are_deduplicated_and_ordered(con: duckdb.DuckDBPyConnection, dim_table: str, pk_col: str) -> None:
    total, distinct_orders, unknown_order = con.execute(f"""
        SELECT
            COUNT(*),
            COUNT(DISTINCT sort_order),
            MIN(sort_order) FILTER (WHERE {pk_col} = -1)
        FROM {dim_table}
    """).fetchone()
    assert total <= 10, f"{dim_table} has {total} rows; expected a deduplicated band lookup"
    assert total == distinct_orders, f"{dim_table}.sort_order must be unique"
    assert unknown_order == 0, f"{dim_table} Unknown (-1) member must have sort_order = 0"

def test_physical_measure_bounds(con: duckdb.DuckDBPyConnection) -> None:
    bad_rows = con.execute("""
        SELECT COUNT(*) FROM fact_exoplanets
        WHERE (nasa_mass_earth IS NOT NULL AND nasa_mass_earth <= 0)
           OR (nasa_radius_earth IS NOT NULL AND nasa_radius_earth <= 0)
           OR (discovery_year IS NOT NULL AND discovery_year NOT BETWEEN 1988 AND 2030)
    """).fetchone()[0]
    assert bad_rows == 0, f"Found {bad_rows} rows with out-of-range physical measures"

def test_olap_cube_reconciles_with_fact_table(con: duckdb.DuckDBPyConnection) -> None:
    cube_path = MARTS_DIR / "olap_discovery_cube.parquet"
    if not cube_path.exists():
        pytest.skip("Run `exoplanets-analyze` to materialize marts before testing cube.")
    fact_total = con.execute("SELECT COUNT(*) FROM fact_exoplanets").fetchone()[0]
    cube_grand_total = con.execute(f"""
        SELECT planet_count
        FROM '{cube_path.as_posix()}'
        WHERE discovery_era = 'ALL_ERAS' AND detection_method = 'ALL_METHODS' AND planet_type = 'ALL_TYPES'
    """).fetchone()[0]
    assert cube_grand_total == fact_total, (f"CUBE grand total ({cube_grand_total}) != fact_exoplanets count ({fact_total})")

def test_timeline_mart_cumulative_total(con: duckdb.DuckDBPyConnection) -> None:
    timeline_path = MARTS_DIR / "planets_discovery_year_timeline.parquet"
    if not timeline_path.exists():
        pytest.skip("Run `exoplanets-analyze` to materialize marts before testing timeline.")
    expected_total = con.execute("SELECT COUNT(*) FROM fact_exoplanets WHERE discovery_year IS NOT NULL").fetchone()[0]
    max_cumulative = con.execute(f"SELECT MAX(cumulative_planets) FROM '{timeline_path.as_posix()}'").fetchone()[0]
    assert max_cumulative == expected_total