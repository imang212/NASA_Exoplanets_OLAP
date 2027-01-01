# NASA Exoplanets OLAP — Database Schema
Star-schema data warehouse for confirmed exoplanets, ingested with **`dlt`**, transformed with **`dbt-duckdb`**, and stored in **DuckDB** (with optional **Apache Parquet** mart exports). This document describes the v2.0 ELT warehouse schema (fact grain: **one row per confirmed exoplanet**, **6,400+ planets** in the live NASA TAP snapshot).

<p align="center">
  <a href="olap_schema_erd.svg">
    <img src="olap_schema_erd.svg" width="900" alt="NASA Exoplanets OLAP Star Schema ERD">
  </a>
</p>

>Explore the full model-level lineage DAG and live column metadata with `dbt docs generate --project-dir dbt --profiles-dir dbt && dbt docs serve --project-dir dbt --profiles-dir dbt`.

## 1. Design overview
| DuckDB Schema | Layer | Materialization | Description |
| :--- | :--- | :--- | :--- |
| `raw_nasa` | Raw (`dlt`) | `merge` tables | Live NASA Exoplanet Archive TAP snapshots (`pscomppars`, `ps_dates`) + `_dlt_*` state/load metadata |
| `staging` | Staging (`dbt`) | `view` | Type casting, unit conversion (`pc → ly`), magnitude fallback, derived category codes, MD5 keys, and date deduplication |
| `seeds` | Static Dimensions (`dbt`) | `seed` tables | 5 conformed banded lookup dimensions with `sort_order` and range bounds |
| `marts` | Core Warehouse (`dbt`) | `table` / `incremental` | 4 dynamic conformed dimensions + incremental `fact_exoplanets` (`merge` on `planet_id`) |
| `analytics` | Analytics Marts (`dbt`) | `table` (+ optional Parquet) | 8 pre-aggregated OLAP marts (`CUBE`, cumulative timeline, heatmaps, distribution tables) |

The model follows **Kimball dimensional modelling**:
* A single **fact table** (`marts.fact_exoplanets`) holds the planet grain, 9 non-null foreign keys, and 10 continuous astrophysical measures.
* **Dimensions** are denormalized, low-cardinality lookup tables with deterministic surrogate keys so incremental loads never shift existing IDs.
* Every dimension contains a dedicated **Unknown member with key `-1`**, so the fact table has **no NULL foreign keys** and every fact row joins cleanly to every dimension.
* Measures may be `NULL` (not measured by NASA); they are **not** replaced by zeros.
* Static category dimensions in `seeds` carry `sort_order` (and min/max bounds) so reports order bands physically rather than alphabetically.

### 1.1 Entity relationships
Each dimension is on the **1 side**; `marts.fact_exoplanets` is on the **many side**.

| Schema & Dimension | Primary key | Foreign key in fact | Cardinality |
| :--- | :--- | :--- | :--- |
| `marts.dim_planet_type` | `planet_type_id` | `planet_type_id` | 1 : N |
| `marts.dim_detection_method` | `detection_method_id` | `detection_method_id` | 1 : N |
| `marts.dim_facility` | `facility_id` | `facility_id` | 1 : N |
| `seeds.dim_mass_category` | `mass_category_id` | `mass_category_id` | 1 : N |
| `seeds.dim_distance_category` | `distance_category_id` | `distance_category_id` | 1 : N |
| `seeds.dim_orbit_category` | `orbit_category_id` | `orbit_category_id` | 1 : N |
| `seeds.dim_brightness_category` | `brightness_category_id` | `brightness_category_id` | 1 : N |
| `seeds.dim_discovery_era` | `discovery_era_id` | `discovery_era_id` | 1 : N |
| `marts.dim_date` | `date_id` | `release_date_id` | 1 : N |

> Note: `marts.dim_date` connects through **`release_date_id`** (NASA publication/release date from `ps`), while discovery time is modelled separately by `discovery_year` and `seeds.dim_discovery_era`.

### 1.2 Transformation lineage (dbt DAG)
<p align="center">
  <a href="dbt_lineage.png">
    <img src="dbt_lineage.png" width="900" alt="NASA Exoplanets dbt Lineage Graph">
  </a>
</p>

## 2. Fact table — `marts.fact_exoplanets`
**Grain:** One row per confirmed exoplanet from NASA `pscomppars`, enriched with default-solution release dates from `ps` (`default_flag = 1`).
**Materialization:** `incremental` (`incremental_strategy = 'merge'`, `unique_key = 'planet_id'`).
**Rows:** 6,488 (live NASA TAP snapshot).

| Column | Type | Role | Description |
| :--- | :--- | :--- | :--- |
| `planet_id` | VARCHAR | PK | Deterministic surrogate planet key (`md5(lower(trim(pl_name)))`) |
| `planet_name` | VARCHAR | Degenerate | Planet name (e.g. `51 Peg b`) |
| `hostname` | VARCHAR | Degenerate | Host star name from NASA |
| `discovery_year` | INTEGER | Degenerate | Year of discovery (`disc_year`) |
| `planet_type_id` | BIGINT | FK | → `marts.dim_planet_type` |
| `detection_method_id` | BIGINT | FK | → `marts.dim_detection_method` |
| `facility_id` | BIGINT | FK | → `marts.dim_facility` |
| `mass_category_id` | INTEGER | FK | → `seeds.dim_mass_category` |
| `distance_category_id` | INTEGER | FK | → `seeds.dim_distance_category` |
| `orbit_category_id` | INTEGER | FK | → `seeds.dim_orbit_category` |
| `brightness_category_id` | INTEGER | FK | → `seeds.dim_brightness_category` |
| `discovery_era_id` | INTEGER | FK | → `seeds.dim_discovery_era` |
| `release_date_id` | INTEGER | FK | → `marts.dim_date` (NASA release date) |
| `distance_ly` | DOUBLE | Measure | Distance from Earth in light years (`sy_dist × 3.26156` from `pscomppars`) |
| `stellar_magnitude` | DOUBLE | Measure | Apparent stellar magnitude (`COALESCE(sy_vmag, sy_gaiamag)` from `pscomppars`) |
| `orbital_period_days` | DOUBLE | Measure | Orbital period in days (`pl_orbper` from `pscomppars`) |
| `nasa_mass_earth` | DOUBLE | Measure | Planet mass in Earth masses (`pl_bmasse`) |
| `nasa_radius_earth` | DOUBLE | Measure | Planet radius in Earth radii (`pl_rade`) |
| `nasa_semi_major_axis` | DOUBLE | Measure | Semi-major axis in AU (`pl_orbsmax`) |
| `nasa_insolation` | DOUBLE | Measure | Stellar insolation (`pl_insol`) |
| `nasa_eq_temp` | DOUBLE | Measure | Equilibrium temperature in K (`pl_eqt`) |
| `star_count` | INTEGER | Measure | Number of stars in the system (`sy_snum`) |
| `planet_count` | INTEGER | Measure | Number of planets in the system (`sy_pnum`) |

Category assignments are computed once in `staging.stg_nasa_pscomppars` (no float joins at query time):
* Planet types are derived from `nasa_radius_earth` (`pl_rade`) with `nasa_mass_earth` (`pl_bmasse`) fallback.
* Mass, distance, orbit, and brightness bands use composite `pscomppars` measures.
* Era bands use `discovery_year` (`disc_year`).

## 3. Dimensions

### 3.1 `marts.dim_planet_type` — 5 rows
Planet composition derived from NASA `pscomppars` radius (`pl_rade`), falling back to Earth mass (`pl_bmasse`) when radius is unavailable:
* **Terrestrial:** `< 1.25 R⊕` (or `< 2 M⊕`)
* **Super Earth:** `1.25 – 2.0 R⊕` (or `2 – 10 M⊕`)
* **Neptune-like:** `2.0 – 6.0 R⊕` (or `10 – 50 M⊕`)
* **Gas Giant:** `≥ 6.0 R⊕` (or `≥ 50 M⊕`)
* **Unknown (`-1`):** both radius and mass are missing

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `planet_type_id` | BIGINT | PK | Deterministic hash key (`-1` for Unknown) |
| `planet_type` | VARCHAR | | Planet class label |

Members: `Unknown (-1)`, `Gas Giant`, `Neptune-like`, `Super Earth`, `Terrestrial`.

### 3.2 `marts.dim_detection_method` — 12 rows
Astronomical discovery technique lookup.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `detection_method_id` | BIGINT | PK | Deterministic hash key (`-1` for Unknown) |
| `detection_method` | VARCHAR | | Detection method name |

Members include `Transit`, `Radial Velocity`, `Microlensing`, `Imaging`, `Astrometry`, `Pulsar Timing`, `Transit Timing Variations`, and `Unknown (-1)`.

### 3.3 `marts.dim_facility` — 74 rows
Discovery observatory or space mission lookup (e.g., Kepler, TESS, La Silla Observatory, W. M. Keck Observatory).

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `facility_id` | BIGINT | PK | Deterministic hash key (`-1` for Unknown) |
| `discovery_facility` | VARCHAR | | Observatory / space mission name |

### 3.4 `seeds.dim_mass_category` — 6 rows
Fixed mass bands seeded from `dbt/seeds/dim_mass_category.csv`, including range bounds for drill-down.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `mass_category_id` | INTEGER | PK | |
| `mass_code` | VARCHAR | | Stable code used during staging |
| `mass_category` | VARCHAR | | Human-readable band label |
| `sort_order` | INTEGER | | Physical ordering (`0` = Unknown) |
| `min_earth_mass` | DOUBLE | | Inclusive lower bound (M⊕) |
| `max_earth_mass` | DOUBLE | | Exclusive upper bound (M⊕), `NULL` = open-ended |

| ID | Code | Category | Range (M⊕) |
| :--- | :--- | :--- | :--- |
| -1 | `UNKNOWN` | Unknown | — |
| 1 | `SUB_EARTH_EARTH` | Earth / Sub-Earth | `< 2` |
| 2 | `SUPER_EARTH` | Super-Earth | `2 – 10` |
| 3 | `NEPTUNE_LIKE` | Neptune-like | `10 – 50` |
| 4 | `SATURN_JUPITER` | Gas Giant | `50 – 300` |
| 5 | `SUPER_JUPITER` | Super-Jupiter | `≥ 300` |

### 3.5 `seeds.dim_distance_category` — 5 rows
Seeded from `dbt/seeds/dim_distance_category.csv`.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `distance_category_id` | INTEGER | PK | |
| `distance_code` | VARCHAR | | Stable code |
| `distance_category` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering (`0` = Unknown) |
| `min_ly` | DOUBLE | | Inclusive lower bound (ly) |
| `max_ly` | DOUBLE | | Exclusive upper bound (ly), `NULL` = open-ended |

Members: Unknown (`-1`), Very Close (`<10 ly`), Close (`10–100 ly`), Medium (`100–1000 ly`), Far (`≥1000 ly`).

### 3.6 `seeds.dim_orbit_category` — 5 rows
Seeded from `dbt/seeds/dim_orbit_category.csv`.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `orbit_category_id` | INTEGER | PK | |
| `orbit_code` | VARCHAR | | Stable code |
| `period_class` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering (`0` = Unknown) |
| `min_days` | DOUBLE | | Inclusive lower bound (days) |
| `max_days` | DOUBLE | | Exclusive upper bound (days), `NULL` = open-ended |

Members: Unknown (`-1`), Very Short (`<10 d`), Short (`10–100 d`), Moderate (`100–1000 d`), Long (`≥1000 d`).

### 3.7 `seeds.dim_brightness_category` — 5 rows
Seeded from `dbt/seeds/dim_brightness_category.csv`.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `brightness_category_id` | INTEGER | PK | |
| `brightness_code` | VARCHAR | | Stable code |
| `brightness_category` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering (`0` = Unknown) |
| `min_mag` | DOUBLE | | Inclusive lower bound (mag) |
| `max_mag` | DOUBLE | | Exclusive upper bound (mag), `NULL` = open-ended |

Members: Unknown (`-1`), Very Bright (`<5 mag`), Bright (`5–10 mag`), Dim (`10–15 mag`), Very Dim (`≥15 mag`).

### 3.8 `seeds.dim_discovery_era` — 5 rows
Discovery periods seeded from `dbt/seeds/dim_discovery_era.csv` for roll-ups and heatmaps.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `discovery_era_id` | INTEGER | PK | |
| `era_code` | VARCHAR | | Stable code |
| `discovery_era` | VARCHAR | | Era label |
| `sort_order` | INTEGER | | Physical ordering (`0` = Unknown) |
| `start_year` | INTEGER | | Inclusive start year, `NULL` = open-ended |
| `end_year` | INTEGER | | Inclusive end year, `NULL` = open-ended |

Members: Unknown (`-1`), Pre-2000 (`→1999`), Early 21st Century (`2000–2009`), Kepler Era (`2010–2019`), Modern Era (`2020+`).

### 3.9 `marts.dim_date` — 434 rows
Calendar dimension over NASA publication release dates (433 distinct dates + Unknown `-1`).

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `date_id` | INTEGER | PK | `YYYYMMDD` integer, `-1` for Unknown |
| `date` | DATE | | Calendar date |
| `year` | INTEGER | | Year |
| `quarter` | INTEGER | | Quarter (`1–4`) |
| `month` | INTEGER | | Month (`1–12`) |
| `month_name` | VARCHAR | | Full English month name |
| `day` | INTEGER | | Day of month |
| `weekday_name` | VARCHAR | | Full English weekday name |

Date range: **2014-05-14 → 2026-12-10** (live snapshot).

## 4. Unknown-member coverage
Foreign keys are never `NULL`. The table below shows fallback `-1` (`Unknown`) counts from the December 2026 NASA TAP snapshot:

| Foreign key | Unknown rows |
| :--- | ---: |
| `planet_type_id` | 7 |
| `detection_method_id` | 0 |
| `facility_id` | 0 |
| `mass_category_id` | 31 |
| `distance_category_id` | 28 |
| `orbit_category_id` | 358 |
| `brightness_category_id` | 299 |
| `discovery_era_id` | 0 |
| `release_date_id` | 0 |

Using NASA `pscomppars` composite parameters significantly reduces missing mass and radius values compared to single-solution tables; filter with a `WHERE` clause (e.g., `WHERE nasa_mass_earth IS NOT NULL`) whenever an exact continuous measurement is required.

## 5. Referential integrity & data contracts
Every `dbt build` automatically executes **94 data tests** across sources, seeds, staging views, dimensions, facts, and analytics marts:

* **Schema YAML tests (`seeds.yml`, `staging.yml`, `dimensions.yml`, `facts.yml`, `analytics.yml`):** Enforce `not_null` and `unique` primary keys, source non-null identifiers, and `relationships` checks for all 9 foreign keys in `marts.fact_exoplanets` (`0` orphan keys allowed).
* **Singular SQL assertions (`dbt/tests/`):**
  * `assert_banded_dims_ordered.sql` — verifies static category dimensions remain deduplicated and properly ordered (`sort_order = 0` for `-1`).
  * `assert_dimension_unknown_members.sql` — guarantees every dimension contains exactly one `-1` (`Unknown`) row.
  * `assert_physical_measure_bounds.sql` — validates positive mass/radius measures and valid discovery years.
  * `assert_olap_cube_reconciles_with_fact.sql` — verifies the `ALL_ERAS`/`ALL_METHODS`/`ALL_TYPES` grand total in `analytics.mart_olap_discovery_cube` equals `COUNT(*)` in `marts.fact_exoplanets`.
  * `assert_timeline_cumulative_total.sql` — confirms `MAX(cumulative_planets)` matches non-null discovery years in `marts.fact_exoplanets`.
* **Ingestion idempotency (`tests/test_ingest_idempotency.py`):** Verified via `pytest` by running the `dlt` pipeline repeatedly and validating `merge` updates without duplicate records.

## 6. OLAP usage examples
```sql
-- Roll-up: planets per discovery era and detection method
SELECT de.discovery_era, dm.detection_method, COUNT(*) AS planets
FROM marts.fact_exoplanets f
JOIN seeds.dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN marts.dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
WHERE de.discovery_era_id <> -1
GROUP BY de.discovery_era, dm.detection_method
ORDER BY planets DESC;
-- Slice + dice: nearby, massive planets discovered since 2010
SELECT f.planet_name, f.distance_ly, f.nasa_mass_earth
FROM marts.fact_exoplanets f
JOIN seeds.dim_distance_category dc ON f.distance_category_id = dc.distance_category_id
WHERE dc.distance_code IN ('VERY_CLOSE', 'CLOSE')
  AND f.discovery_year >= 2010
  AND f.nasa_mass_earth >= 50
ORDER BY f.nasa_mass_earth DESC;
-- Full cube: era × method × planet type
SELECT
    de.discovery_era, dm.detection_method, dp.planet_type,
    COUNT(*) AS planet_count,
    ROUND(MEDIAN(f.nasa_mass_earth), 2) AS median_mass_earth
FROM marts.fact_exoplanets f
JOIN seeds.dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN marts.dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
JOIN marts.dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
GROUP BY CUBE (de.discovery_era, dm.detection_method, dp.planet_type);
```

Pre-computed marts live in the `analytics` schema (`mart_olap_discovery_cube`, `mart_discovery_timeline`, `mart_era_detection_method`, `mart_planet_type_by_year`, `mart_detection_method_by_year`, `mart_distance_type_count`, `mart_distance_brightness_count`, `mart_type_orbit_period_count`) and can be exported to `data/marts/*.parquet` via `exoplanets-plot --export-parquet`.

## 7. Warehouse schemas & rebuild
```plaintext
DuckDB (default: data/warehouse/exoplanets_olap.duckdb, override via DUCKDB_PATH)
├── raw_nasa      # dlt tables: pscomppars, ps_dates, _dlt_loads, _dlt_pipeline_state
├── staging       # dbt views: stg_nasa_pscomppars, stg_nasa_ps_dates
├── seeds         # 5 static category dimensions (dim_*_category, dim_discovery_era)
├── marts         # 4 dynamic dimensions (dim_planet_type, dim_detection_method, dim_facility, dim_date)
│                 # + incremental fact_exoplanets (6,488 rows)
└── analytics     # 8 pre-aggregated OLAP & visualization marts
```

```bash
# 1. Run incremental dlt ingest from live NASA TAP API
exoplanets-ingest --source tap
# 2. Build all dbt seeds, staging views, dimensions, incremental fact, marts & run 94 tests
dbt build --project-dir dbt --profiles-dir dbt
# 3. Export Parquet marts and regenerate charts in graphs/
exoplanets-plot --export-parquet
# 4. Run dlt idempotency tests & linter
pytest -v
ruff check pipelines src tests
# 5. Generate & serve interactive dbt lineage documentation
dbt docs generate --project-dir dbt --profiles-dir dbt
dbt docs serve --project-dir dbt --profiles-dir dbt
```