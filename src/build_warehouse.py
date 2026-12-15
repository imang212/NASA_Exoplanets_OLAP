## Build the NASA Exoplanets OLAP star schema in DuckDB and export to Parquet.
# https://exoplanetarchive.ipac.caltech.edu/cgi-bin/TblView/nph-tblView?app=ExoTbls&config=PS&constraint=default_flag%20%3E0
# pip install duckdb
from __future__ import annotations
from pathlib import Path
import duckdb

RAW_KAGGLE = Path("data/raw/cleaned_5250.csv")
RAW_NASA = Path("data/raw/nasa_ps_default.csv")
WAREHOUSE_DIR = Path("data/warehouse")
FACTS_DIR = WAREHOUSE_DIR / "facts"
DIMS_DIR = WAREHOUSE_DIR / "dimensions"
DUCKDB_PATH = WAREHOUSE_DIR / "exoplanets_olap.duckdb"

def ensure_raw_files() -> None:
    missing = [p for p in (RAW_KAGGLE, RAW_NASA) if not p.exists()]
    if missing:
        missing_str = ", ".join(str(p) for p in missing)
        raise FileNotFoundError(f"Missing raw input file(s): {missing_str}. " "Run `python src/fetch_data.py` first.")

def build_warehouse() -> None:
    ensure_raw_files()
    FACTS_DIR.mkdir(parents=True, exist_ok=True)
    DIMS_DIR.mkdir(parents=True, exist_ok=True)
    # create a new DuckDB database file
    con = duckdb.connect(str(DUCKDB_PATH))
    # 1. Staging table: join Kaggle catalog with canonical NASA TAP snapshot
    # QUALIFY prevents any accidental fan-out if NASA has duplicate rows per planet
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_exoplanets AS
        WITH nasa_dedup AS (
            SELECT
                pl_name,
                hostname,
                disc_facility,
                pl_pubdate,
                TRY_CAST(releasedate AS DATE) AS release_date,
                CAST(pl_bmasse AS DOUBLE) AS nasa_mass_earth,
                CAST(pl_rade AS DOUBLE) AS nasa_radius_earth,
                CAST(pl_orbper AS DOUBLE) AS nasa_orbital_period,
                CAST(pl_orbsmax AS DOUBLE) AS nasa_semi_major_axis,
                CAST(pl_insol AS DOUBLE) AS nasa_insolation,
                CAST(pl_eqt AS DOUBLE) AS nasa_eq_temp,
                st_spectype,
                CAST(sy_snum AS INTEGER) AS star_count,
                CAST(sy_pnum AS INTEGER) AS planet_count
            FROM read_csv_auto('{RAW_NASA.as_posix()}')
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY LOWER(TRIM(pl_name))
                ORDER BY TRY_CAST(releasedate AS DATE) DESC NULLS LAST
            ) = 1
        )
        SELECT
            ROW_NUMBER() OVER (ORDER BY LOWER(TRIM(e.name))) AS planet_id,
            TRIM(e.name) AS planet_name,
            n.hostname,
            COALESCE(TRIM(e.planet_type), 'Unknown') AS planet_type,
            COALESCE(TRIM(e.detection_method), 'Unknown') AS detection_method,
            COALESCE(TRIM(n.disc_facility), 'Unknown') AS discovery_facility,
            TRY_CAST(e.discovery_year AS INTEGER) AS discovery_year,
            n.pl_pubdate,
            n.release_date,
            TRY_CAST(e.distance AS DOUBLE) AS distance_ly,
            TRY_CAST(e.stellar_magnitude AS DOUBLE) AS stellar_magnitude,
            TRY_CAST(e.orbital_period AS DOUBLE) AS orbital_period_days,
            TRY_CAST(e.mass_multiplier AS DOUBLE) AS mass_multiplier,
            n.nasa_mass_earth,
            n.nasa_radius_earth,
            n.nasa_semi_major_axis,
            n.nasa_insolation,
            n.nasa_eq_temp,
            n.st_spectype,
            n.star_count,
            n.planet_count,
            -- Pre-classify into canonical category codes (no float joins later)
            CASE
                WHEN n.nasa_mass_earth IS NULL THEN 'UNKNOWN'
                WHEN n.nasa_mass_earth < 2 THEN 'SUB_EARTH_EARTH'
                WHEN n.nasa_mass_earth < 10 THEN 'SUPER_EARTH'
                WHEN n.nasa_mass_earth < 50 THEN 'NEPTUNE_LIKE'
                WHEN n.nasa_mass_earth < 300 THEN 'SATURN_JUPITER'
                ELSE 'SUPER_JUPITER'
            END AS mass_code,
            CASE
                WHEN TRY_CAST(e.distance AS DOUBLE) IS NULL THEN 'UNKNOWN'
                WHEN TRY_CAST(e.distance AS DOUBLE) < 10 THEN 'VERY_CLOSE'
                WHEN TRY_CAST(e.distance AS DOUBLE) < 100 THEN 'CLOSE'
                WHEN TRY_CAST(e.distance AS DOUBLE) < 1000 THEN 'MEDIUM'
                ELSE 'FAR'
            END AS distance_code,
            CASE
                WHEN TRY_CAST(e.orbital_period AS DOUBLE) IS NULL THEN 'UNKNOWN'
                WHEN TRY_CAST(e.orbital_period AS DOUBLE) < 10 THEN 'VERY_SHORT'
                WHEN TRY_CAST(e.orbital_period AS DOUBLE) < 100 THEN 'SHORT'
                WHEN TRY_CAST(e.orbital_period AS DOUBLE) < 1000 THEN 'MODERATE'
                ELSE 'LONG'
            END AS orbit_code,
            CASE
                WHEN TRY_CAST(e.stellar_magnitude AS DOUBLE) IS NULL THEN 'UNKNOWN'
                WHEN TRY_CAST(e.stellar_magnitude AS DOUBLE) < 5 THEN 'VERY_BRIGHT'
                WHEN TRY_CAST(e.stellar_magnitude AS DOUBLE) < 10 THEN 'BRIGHT'
                WHEN TRY_CAST(e.stellar_magnitude AS DOUBLE) < 15 THEN 'DIM'
                ELSE 'VERY_DIM'
            END AS brightness_code,
            CASE
                WHEN TRY_CAST(e.discovery_year AS INTEGER) IS NULL THEN 'UNKNOWN'
                WHEN TRY_CAST(e.discovery_year AS INTEGER) < 2000 THEN 'PRE_2000'
                WHEN TRY_CAST(e.discovery_year AS INTEGER) < 2010 THEN 'EARLY_2000S'
                WHEN TRY_CAST(e.discovery_year AS INTEGER) < 2020 THEN 'KEPLER_ERA'
                ELSE 'MODERN_ERA'
            END AS era_code
        FROM read_csv_auto('{RAW_KAGGLE.as_posix()}') e
        LEFT JOIN nasa_dedup n
            ON LOWER(TRIM(e.name)) = LOWER(TRIM(n.pl_name));
    """)

    con.table("stg_exoplanets").show()
    print(con.execute("DESCRIBE stg_exoplanets").fetchdf())
    # query
    #print(con.execute("""
    #        SELECT name, discovery_year
    #        FROM stg_exoplanets
    #        WHERE discovery_year > 2010
    #        ORDER BY discovery_year ASC
    #    """).fetchdf())

    # True low-cardinality lookup dimensions (deterministic keys + Unknown = -1)
    con.execute("""
        CREATE OR REPLACE TABLE dim_planet_type AS
        SELECT -1 AS planet_type_id, 'Unknown' AS planet_type
        UNION ALL
        SELECT
            ROW_NUMBER() OVER (ORDER BY planet_type) AS planet_type_id, planet_type
        FROM (
            SELECT DISTINCT planet_type
            FROM stg_exoplanets
            WHERE planet_type <> 'Unknown'
        );

        CREATE OR REPLACE TABLE dim_detection_method AS
        SELECT -1 AS detection_method_id, 'Unknown' AS detection_method
        UNION ALL
        SELECT
            ROW_NUMBER() OVER (ORDER BY detection_method) AS detection_method_id, detection_method
        FROM (
            SELECT DISTINCT detection_method
            FROM stg_exoplanets
            WHERE detection_method <> 'Unknown'
        );

        CREATE OR REPLACE TABLE dim_facility AS
        SELECT -1 AS facility_id, 'Unknown' AS discovery_facility
        UNION ALL
        SELECT
            ROW_NUMBER() OVER (ORDER BY discovery_facility) AS facility_id, discovery_facility
        FROM (
            SELECT DISTINCT discovery_facility
            FROM stg_exoplanets
            WHERE discovery_facility <> 'Unknown'
        );

        CREATE OR REPLACE TABLE dim_mass_category AS
        SELECT * FROM (VALUES
            (-1, 'UNKNOWN',         'Unknown',                   0, NULL,  NULL),
            ( 1, 'SUB_EARTH_EARTH', 'Earth / Sub-Earth (<2 M⊕)', 1, 0.0,   2.0),
            ( 2, 'SUPER_EARTH',     'Super-Earth (2–10 M⊕)',     2, 2.0,   10.0),
            ( 3, 'NEPTUNE_LIKE',    'Neptune-like (10–50 M⊕)',   3, 10.0,  50.0),
            ( 4, 'SATURN_JUPITER',  'Gas Giant (50–300 M⊕)',     4, 50.0,  300.0),
            ( 5, 'SUPER_JUPITER',   'Super-Jupiter (≥300 M⊕)',   5, 300.0, NULL)
        ) AS t(mass_category_id, mass_code, mass_category, sort_order, min_earth_mass, max_earth_mass);

        CREATE OR REPLACE TABLE dim_distance_category AS
        SELECT * FROM (VALUES
            (-1, 'UNKNOWN',    'Unknown',           0, NULL,   NULL),
            ( 1, 'VERY_CLOSE', 'Very Close (<10 ly)',  1, 0.0,    10.0),
            ( 2, 'CLOSE',      'Close (10–100 ly)',    2, 10.0,   100.0),
            ( 3, 'MEDIUM',     'Medium (100–1000 ly)', 3, 100.0,  1000.0),
            ( 4, 'FAR',        'Far (≥1000 ly)',       4, 1000.0, NULL)
        ) AS t(distance_category_id, distance_code, distance_category, sort_order, min_ly, max_ly);

        CREATE OR REPLACE TABLE dim_orbit_category AS
        SELECT * FROM (VALUES
            (-1, 'UNKNOWN',    'Unknown',               0, NULL,   NULL),
            ( 1, 'VERY_SHORT', 'Very Short (<10 d)',    1, 0.0,    10.0),
            ( 2, 'SHORT',      'Short (10–100 d)',      2, 10.0,   100.0),
            ( 3, 'MODERATE',   'Moderate (100–1000 d)', 3, 100.0,  1000.0),
            ( 4, 'LONG',       'Long (≥1000 d)',        4, 1000.0, NULL)
        ) AS t(orbit_category_id, orbit_code, period_class, sort_order, min_days, max_days);

        CREATE OR REPLACE TABLE dim_brightness_category AS
        SELECT * FROM (VALUES
            (-1, 'UNKNOWN',     'Unknown',              0, NULL, NULL),
            ( 1, 'VERY_BRIGHT', 'Very Bright (<5 mag)', 1, NULL, 5.0),
            ( 2, 'BRIGHT',      'Bright (5–10 mag)',    2, 5.0,  10.0),
            ( 3, 'DIM',         'Dim (10–15 mag)',      3, 10.0, 15.0),
            ( 4, 'VERY_DIM',    'Very Dim (≥15 mag)',   4, 15.0, NULL)
        ) AS t(brightness_category_id, brightness_code, brightness_category, sort_order, min_mag, max_mag);

        CREATE OR REPLACE TABLE dim_discovery_era AS
        SELECT * FROM (VALUES
            (-1, 'UNKNOWN',     'Unknown',            0, NULL, NULL),
            ( 1, 'PRE_2000',    'Pre-2000',           1, NULL, 1999),
            ( 2, 'EARLY_2000S', 'Early 21st Century', 2, 2000, 2009),
            ( 3, 'KEPLER_ERA',  'Kepler Era',         3, 2010, 2019),
            ( 4, 'MODERN_ERA',  'Modern Era (2020+)', 4, 2020, NULL)
        ) AS t(discovery_era_id, era_code, discovery_era, sort_order, start_year, end_year);

        CREATE OR REPLACE TABLE dim_date AS
        SELECT
            -1 AS date_id,
            CAST(NULL AS DATE) AS date,
            CAST(NULL AS INTEGER) AS year,
            CAST(NULL AS INTEGER) AS quarter,
            CAST(NULL AS INTEGER) AS month,
            'Unknown' AS month_name,
            CAST(NULL AS INTEGER) AS day,
            'Unknown' AS weekday_name
        UNION ALL
        SELECT
            CAST(strftime(release_date, '%Y%m%d') AS INTEGER) AS date_id,
            release_date AS date,
            CAST(date_part('year', release_date) AS INTEGER) AS year,
            CAST(date_part('quarter', release_date) AS INTEGER) AS quarter,
            CAST(date_part('month', release_date) AS INTEGER) AS month,
            strftime(release_date, '%B') AS month_name,
            CAST(date_part('day', release_date) AS INTEGER) AS day,
            strftime(release_date, '%A') AS weekday_name
        FROM (
            SELECT DISTINCT release_date
            FROM stg_exoplanets
            WHERE release_date IS NOT NULL
            ORDER BY release_date
        );
    """)

    # Clean star-schema fact table (identifiers + surrogate FKs + numeric measures)
    con.execute("""
        CREATE OR REPLACE TABLE fact_exoplanets AS
        SELECT
            s.planet_id,
            s.planet_name,
            s.hostname,
            s.discovery_year,
            -- Foreign keys (never NULL; Unknown maps to -1)
            COALESCE(p.planet_type_id, -1) AS planet_type_id,
            COALESCE(m.detection_method_id, -1) AS detection_method_id,
            COALESCE(f.facility_id, -1) AS facility_id,
            COALESCE(mc.mass_category_id, -1) AS mass_category_id,
            COALESCE(dc.distance_category_id, -1) AS distance_category_id,
            COALESCE(oc.orbit_category_id, -1) AS orbit_category_id,
            COALESCE(bc.brightness_category_id, -1) AS brightness_category_id,
            COALESCE(de.discovery_era_id, -1) AS discovery_era_id,
            COALESCE(dt.date_id, -1) AS release_date_id,
            -- Numeric measures
            s.distance_ly,
            s.stellar_magnitude,
            s.orbital_period_days,
            s.nasa_mass_earth,
            s.nasa_radius_earth,
            s.nasa_semi_major_axis,
            s.nasa_insolation,
            s.nasa_eq_temp,
            s.star_count,
            s.planet_count
        FROM stg_exoplanets s
        LEFT JOIN dim_planet_type p ON s.planet_type = p.planet_type
        LEFT JOIN dim_detection_method m ON s.detection_method = m.detection_method
        LEFT JOIN dim_facility f ON s.discovery_facility = f.discovery_facility
        LEFT JOIN dim_mass_category mc ON s.mass_code = mc.mass_code
        LEFT JOIN dim_distance_category dc ON s.distance_code = dc.distance_code
        LEFT JOIN dim_orbit_category oc ON s.orbit_code = oc.orbit_code
        LEFT JOIN dim_brightness_category bc ON s.brightness_code = bc.brightness_code
        LEFT JOIN dim_discovery_era de ON s.era_code = de.era_code
        LEFT JOIN dim_date dt ON s.release_date = dt.date;
    """)
    #print(con.execute("DESCRIBE fact_exoplanets").fetchdf())
    #print(con.execute("SHOW TABLES").fetchdf())

    # Automated star-schema integrity checks
    fk_checks = [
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
    for fk_col, dim_table, pk_col in fk_checks:
        orphans = con.execute(f"""
            SELECT COUNT(*)
            FROM fact_exoplanets f
            LEFT JOIN {dim_table} d ON f.{fk_col} = d.{pk_col}
            WHERE d.{pk_col} IS NULL
        """).fetchone()[0]
        assert orphans == 0, f"Referential integrity failed: {orphans} orphan rows in {fk_col} -> {dim_table}"
    
    # Export Parquet warehouse layers
    con.execute(f"COPY fact_exoplanets TO '{(FACTS_DIR / 'fact_exoplanets.parquet').as_posix()}' (FORMAT PARQUET);")
    dim_tables = ["dim_planet_type", "dim_detection_method", "dim_facility", "dim_mass_category", "dim_distance_category", "dim_orbit_category", "dim_brightness_category", "dim_discovery_era", "dim_date",]
    for table in dim_tables:
        out_path = (DIMS_DIR / f"{table}.parquet").as_posix()
        con.execute(f"COPY {table} TO '{out_path}' (FORMAT PARQUET);")

    # 6. Summary check
    fact_count = con.execute("SELECT COUNT(*) FROM fact_exoplanets").fetchone()[0]
    print("\nRelease counts by year/month (top 10):")
    print(con.execute("""
        SELECT d.year, d.month, d.month_name, COUNT(*) AS planet_count
        FROM fact_exoplanets f
        JOIN dim_date d ON f.release_date_id = d.date_id
        WHERE d.date_id <> -1
        GROUP BY d.year, d.month, d.month_name
        ORDER BY d.year DESC, d.month DESC
        LIMIT 10;
    """).fetchdf())
    con.close()
    print(f"[OK] Built star schema in {DUCKDB_PATH} and exported Parquet files ({fact_count:,} fact rows).")

if __name__ == "__main__":
    build_warehouse()