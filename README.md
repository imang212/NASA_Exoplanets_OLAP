[![dbt Docs](https://img.shields.io/badge/dbt%20Docs-Live%20Lineage-FF694B.svg?style=flat-square&logo=dbt&logoColor=white)](https://imang212.github.io/NASA_Exoplanets_OLAP/)
[![CI](https://github.com/imang212/NASA_Exoplanets_OLAP/actions/workflows/ci.yml/badge.svg)](https://github.com/imang212/NASA_Exoplanets_OLAP/actions/workflows/ci.yml)
[![Python: 3.10+](https://img.shields.io/badge/Python-3.10+-blue.svg?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![dlt](https://img.shields.io/badge/Ingest-dlt-59C1BD.svg?style=flat-square)](https://dlthub.com/)
[![dbt-duckdb](https://img.shields.io/badge/Transform-dbt--duckdb-FF694B.svg?style=flat-square&logo=dbt&logoColor=white)](https://docs.getdbt.com/)
[![DuckDB](https://img.shields.io/badge/Engine-DuckDB-FFF000.svg?style=flat-square&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](https://opensource.org/licenses/MIT)

# 🪐 NASA Exoplanets OLAP Data Warehouse
An end-to-end **ELT Data Warehouse & Analytics pipeline** built with **`dlt`**, **`dbt-duckdb`**, **DuckDB**, and **GitHub Actions CI** to analyze confirmed exoplanets from the NASA Exoplanet Archive. Live astronomical catalogs (`pscomppars` and `ps`) are ingested incrementally with idempotent `merge` loads, transformed through a layered **dbt** DAG (`raw_nasa` → `staging` → `seeds` / `marts` → `analytics`) into a **Kimball Star Schema** (`fact_exoplanets` + 9 conformed dimensions), validated by **94 automated dbt data tests** and `pytest` idempotency checks, and visualized into analytical charts and Parquet marts.

> **Version note:** The original pure-Python/SQL implementation is preserved at tag [`v1.0.0`](https://github.com/imang212/NASA_Exoplanets_OLAP/releases/tag/v1.0.0).

## Quick Start
### 1. Clone and install (Python 3.10–3.12 recommended)
```bash
git clone [https://github.com/imang212/NASA_Exoplanets_OLAP.git](https://github.com/imang212/NASA_Exoplanets_OLAP.git)
cd NASA_Exoplanets_OLAP

python3.12 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

### 2. Run the full pipeline (live NASA TAP API)
```bash
# 1. Incremental dlt ingest into DuckDB schema `raw_nasa` (write_disposition="merge")
exoplanets-ingest --source tap
# 2. Build seeds, staging views, dimensions, incremental fact table, 8 analytics marts & run 94 data tests
dbt build --project-dir dbt --profiles-dir dbt
# 3. Export Parquet marts and regenerate all 7 analytical charts in graphs/
exoplanets-plot --export-parquet
# 4. Generate and browse the interactive dbt lineage graph & data dictionary
dbt docs generate --project-dir dbt --profiles-dir dbt
dbt docs serve --project-dir dbt --profiles-dir dbt
```

### 3. Fast offline test run (same workflow as GitHub Actions CI)
```bash
export DUCKDB_PATH="data/warehouse/test_ci.duckdb"
rm -f "$DUCKDB_PATH" "${DUCKDB_PATH}.wal"
# Run dlt ingest twice on deterministic 40-planet fixtures
exoplanets-ingest --source csv \
  --comp-path tests/fixtures/nasa_pscomppars_sample.csv \
  --dates-path tests/fixtures/nasa_ps_dates_sample.csv
exoplanets-ingest --source csv \
  --comp-path tests/fixtures/nasa_pscomppars_sample.csv \
  --dates-path tests/fixtures/nasa_ps_dates_sample.csv
# Run dbt build twice to verify both initial load and incremental merge path
dbt build --project-dir dbt --profiles-dir dbt
dbt build --project-dir dbt --profiles-dir dbt
# Run pytest idempotency tests and ruff linter
pytest -v
ruff check pipelines src tests
```

## Architecture & Data Flow
```text
NASA TAP API (pscomppars & ps)  ──┐
  (or offline CSV fixtures)       ├──▶ pipelines/nasa_ingest.py (dlt merge)
                                  └──▶ DuckDB: raw_nasa.{pscomppars, ps_dates}
                                               │
                                               ▼  dbt build (dbt-duckdb)
                                    ┌─ staging.*   (views: casting, pc→ly, MD5 keys, dedup)
                                    ├─ seeds.*     (5 static banded lookup dimensions)
                                    ├─ marts.*     (4 dynamic dimensions + incremental fact_exoplanets)
                                    └─ analytics.* (8 pre-aggregated OLAP & chart marts)
                                               │
                                               ▼  src/plot_charts.py (--export-parquet)
                                    data/marts/*.parquet  +  graphs/*.png
```

<p align="center">
  <a href="dbt_lineage.png">
    <img src="dbt_lineage.png" width="900" alt="NASA Exoplanets dbt Lineage Graph">
  </a>
</p>

### Key Engineering Highlights
* **Incremental, Idempotent Ingestion (`dlt`):** Loads live NASA TAP tables (`pscomppars` and `ps WHERE default_flag = 1`) into DuckDB using `write_disposition="merge"` with automated state tracking. Repeated runs update changed records in place without creating duplicates (verified by `pytest`).
* **Modular `dbt-duckdb` Star Schema:** Separates staging views, 5 CSV seed dimensions, 4 dynamically generated dimensions, an **`incremental` merge fact table** (`marts.fact_exoplanets`), and 8 analytical marts across clean DuckDB schemas (`raw_nasa`, `staging`, `seeds`, `marts`, `analytics`).
* **Deterministic Surrogate Keys & Zero `NULL` Foreign Keys:** Uses stable MD5 `planet_id` hashes and deterministic `BIGINT` dimension hashes so incremental updates never shift existing IDs. Missing attributes map to an explicit `-1` (`Unknown`) member in every dimension.
* **94 Automated Data Quality Tests:** Combines dbt YAML schema tests (`not_null`, `unique`, and `relationships` across all 9 foreign keys) with 5 singular SQL contract tests (physical bounds, ordered bands, `-1` coverage, OLAP `CUBE` reconciliation, and cumulative timeline checks).
* **Automated CI/CD (GitHub Actions):** Every push and pull request runs `ruff`, `dlt` ingestion on deterministic fixtures, two consecutive `dbt build` passes (validating the incremental branch), `pytest`, chart rendering, and `dbt docs generate`.

## Star Schema Design
**Grain:** One row per confirmed exoplanet (`6,488` rows in `marts.fact_exoplanets` as of the live NASA TAP snapshot).

<p align="center">
  <a href="docs/olap_schema_erd.svg">
    <img src="docs/olap_schema_erd.svg" width="900" alt="NASA Exoplanets OLAP Star Schema ERD">
  </a>
</p>

> For full column definitions, band thresholds, dbt schema mapping, and `-1` (`Unknown`) coverage, see [`docs/OLAP_SCHEMA.md`](docs/OLAP_SCHEMA.md). Run `dbt docs serve --project-dir dbt --profiles-dir dbt` to explore the full interactive lineage DAG.

### Warehouse Tables
### Warehouse Tables
| Schema & Table | Layer / Materialization | Rows | Description |
| :--- | :--- | ---: | :--- |
| `marts.fact_exoplanets` | Fact (`incremental` merge) | 6,488 | Deterministic MD5 `planet_id`, 9 non-null FKs, and continuous measures (distance, magnitude, orbital period, Earth mass/radius, insolation, temperature, system counts) |
| `marts.dim_planet_type` | Dimension (`table`) | 5 | Planet classification derived from NASA Earth radius (`pl_rade`) with mass (`pl_bmasse`) fallback (Gas Giant, Super Earth, Neptune-like, Terrestrial, Unknown) |
| `marts.dim_detection_method` | Dimension (`table`) | 12 | Astronomical discovery technique (Transit, Radial Velocity, Microlensing, Imaging, etc.) |
| `marts.dim_facility` | Dimension (`table`) | 74 | Discovery observatory or space mission (Kepler, TESS, La Silla Observatory, etc.) |
| `seeds.dim_mass_category` | Dimension (`seed`) | 6 | Standardized mass bands in Earth masses (M⊕) with `min_earth_mass` / `max_earth_mass` thresholds |
| `seeds.dim_distance_category` | Dimension (`seed`) | 5 | Proximity tiers in light years (`<10` to `≥1000 ly`) |
| `seeds.dim_orbit_category` | Dimension (`seed`) | 5 | Orbital period classes in days (`<10 d` to `≥1000 d`) |
| `seeds.dim_brightness_category` | Dimension (`seed`) | 5 | Host-star apparent magnitude tiers (`<5 mag` to `≥15 mag`) |
| `seeds.dim_discovery_era` | Dimension (`seed`) | 5 | Chronological discovery eras (Pre-2000, Early 21st Century, Kepler Era, Modern Era) |
| `marts.dim_date` | Dimension (`table`) | 434 | Release date calendar dimension (`YYYYMMDD` surrogate key with year, quarter, month, weekday) |

## Analytical Insights & Visuals
**Discovery Era vs. Detection Method** — Transit surveys surged during the Kepler Era, overtaking earlier Radial Velocity dominance.
<p align="center">
  <img src="graphs/exoplanet_era_detection_heatmap.png" width="820" alt="Exoplanet Discovery Era vs Detection Method Heatmap">
</p>

| Analysis | Visualization |
| :--- | :--- |
| **Discovery Timeline & 3-Year Trend** — Exponential growth driven by Kepler (2014/2016) and TESS | ![Discovery Timeline](graphs/exoplanet_discovery_timeline.png) |
| **Detection Methods Over Time** — Shift from Radial Velocity dominance to Transit surveys | ![Detection Methods by Year](graphs/bar_plot_detection_method_by_year.png) |
| **Planet Types by Year** — Surge in Super-Earth and Neptune-like detections during the Kepler Era | ![Planet Types by Year](graphs/bar_plot_planet_type_by_year.png) |
| **Distance vs. Stellar Brightness** — Apparent magnitude increases with distance (positive Pearson correlation) | ![Distance vs Brightness](graphs/bar_plot_planet_distance_brightness.png) |
| **Planet Type vs. Distance** — Distribution of discovered classes across proximity tiers | ![Planet Type vs Distance](graphs/bar_plot_planet_type_distance.png) |
| **Planet Type vs. Orbital Period** — Short-period observational bias across transit-detected worlds | ![Planet Type vs Orbital Period](graphs/bar_plot_planet_type_orbit_period.png) |

## Example OLAP Queries
### Multi-Dimensional `CUBE` Aggregation
Materialized as `analytics.mart_olap_discovery_cube` (and exportable to `data/marts/olap_discovery_cube.parquet`):

```sql
SELECT
    COALESCE(de.discovery_era, 'ALL_ERAS') AS discovery_era,
    COALESCE(dm.detection_method, 'ALL_METHODS') AS detection_method,
    COALESCE(dp.planet_type, 'ALL_TYPES') AS planet_type,
    COUNT(*) AS planet_count,
    ROUND(MEDIAN(f.nasa_mass_earth), 2) AS median_mass_earth,
    ROUND(MEDIAN(f.nasa_radius_earth), 2) AS median_radius_earth,
    ROUND(MEDIAN(f.orbital_period_days), 2) AS median_orbit_days
FROM marts.fact_exoplanets f
JOIN seeds.dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN marts.dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
JOIN marts.dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
GROUP BY CUBE (de.discovery_era, dm.detection_method, dp.planet_type)
ORDER BY planet_count DESC;
```

### Cumulative & Rolling Window Timeline
Materialized as `analytics.mart_discovery_timeline` (and exportable to `data/marts/planets_discovery_year_timeline.parquet`):

```sql
WITH yearly AS (
    SELECT discovery_year, COUNT(*) AS num_planets
    FROM marts.fact_exoplanets
    WHERE discovery_year IS NOT NULL
    GROUP BY discovery_year
)
SELECT
    discovery_year,
    num_planets,
    SUM(num_planets) OVER (ORDER BY discovery_year) AS cumulative_planets,
    ROUND(AVG(num_planets) OVER (
        ORDER BY discovery_year
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ), 1) AS rolling_3yr_avg
FROM yearly
ORDER BY discovery_year;
```

## Project Structure
```text
├── .github/workflows/
│   └── ci.yml                          # GitHub Actions CI (ruff, dlt, 2x dbt build, pytest, charts, dbt docs)
├── pipelines/
│   └── nasa_ingest.py                  # dlt incremental merge pipeline (TAP API & offline CSV modes)
├── dbt/
│   ├── dbt_project.yml                 # dbt project config & schema/materialization defaults
│   ├── profiles.yml                    # DuckDB connection via env_var('DUCKDB_PATH')
│   ├── macros/
│   │   └── generate_schema_name.sql    # Clean schema naming (seeds, staging, marts, analytics)
│   ├── seeds/                          # 5 static category dimensions + seeds.yml
│   ├── models/
│   │   ├── staging/                    # sources.yml, stg_nasa_pscomppars, stg_nasa_ps_dates
│   │   └── marts/
│   │       ├── dimensions/             # dim_planet_type, dim_detection_method, dim_facility, dim_date
│   │       ├── facts/                  # fact_exoplanets (incremental merge) + FK contract tests
│   │       └── analytics/              # 8 OLAP & chart marts (CUBE, timeline, heatmap, distributions)
│   └── tests/                          # 5 singular SQL data-contract assertions
├── src/
│   └── plot_charts.py                  # Renders 7 PNG charts from DuckDB/Parquet marts (--export-parquet)
├── tests/
│   ├── fixtures/                       # Deterministic 40-planet CSV fixtures for fast offline CI
│   └── test_ingest_idempotency.py      # pytest checks for dlt idempotency & merge updates
├── data/                               # Gitignored local DuckDB warehouse & optional Parquet exports
├── docs/
│   ├── OLAP_SCHEMA.md                  # Full star schema data dictionary
│   ├── olap_schema_erd.svg             # Conceptual star schema ERD
│   └── ODM25_PoklopPatrik_CZ.pdf
├── graphs/                             # Exported analytical PNG charts
├── pyproject.toml                      # Dependencies, ruff config & CLI entry points
└── README.md
```

## Tech Stack
| Layer | Technology |
| :--- | :--- |
| **Ingestion** | [dlt (`dlt[duckdb]`)](https://dlthub.com/), Python 3.10+, `requests` (NASA TAP API) |
| **Transformation & Testing** | [dbt-duckdb](https://github.com/duckdb/dbt-duckdb) (staging, seeds, incremental models, 94 data tests, `dbt docs`) |
| **OLAP Engine & Storage** | [DuckDB](https://duckdb.org/) & [Apache Parquet](https://parquet.apache.org/) |
| **Quality & CI/CD** | GitHub Actions, `pytest`, `ruff` |
| **Analytics & Plotting** | Pandas, NumPy, Matplotlib, Seaborn |
| **Packaging** | `pyproject.toml` (PEP 621) with CLI entry points (`exoplanets-ingest`, `exoplanets-plot`) |

## Data Sources & Acknowledgements
All data is fetched directly from the **NASA Exoplanet Archive** (Caltech IPAC) via its public [TAP API](https://exoplanetarchive.ipac.caltech.edu/docs/TAP/using_tap.html):

* **Planetary Systems Composite Parameters (`pscomppars`):** [Official Table](https://exoplanetarchive.ipac.caltech.edu/cgi-bin/TblView/nph-tblView?app=ExoTbls&config=PSCompPars) — primary canonical catalog (one row per confirmed exoplanet) supplying composite astrophysical and host-star parameters.
* **Planetary Systems (`ps`, `default_flag = 1`):** [Official Table](https://exoplanetarchive.ipac.caltech.edu/cgi-bin/TblView/nph-tblView?app=ExoTbls&config=PS&constraint=default_flag%20%3E0) — default parameter solution metadata (`pl_pubdate`, `releasedate`) used to populate `marts.dim_date`.
