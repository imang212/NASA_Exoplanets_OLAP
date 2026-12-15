[![Python: 3.10+](https://img.shields.io/badge/Python-3.10+-blue.svg?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![DuckDB: 1.1+](https://img.shields.io/badge/Database-DuckDB-FFF000.svg?style=flat-square&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![Storage: Parquet](https://img.shields.io/badge/Storage-Apache%20Parquet-00A6AF.svg?style=flat-square&logo=apache-parquet&logoColor=white)](https://parquet.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](https://opensource.org/licenses/MIT)

# 🪐 NASA Exoplanets OLAP Data Warehouse
An end-to-end **OLAP Data Warehouse & Lakehouse pipeline** built with **DuckDB**, **Apache Parquet**, and **Python** to analyze confirmed exoplanets from the NASA Exoplanet Archive. Raw astronomical catalogs are ingested idempotently via the NASA Exoplanet Archive TAP API (`pscomppars` and `ps`), transformed into a normalized **Kimball Star Schema** (`fact_exoplanets` + 9 deduplicated dimensions), validated for referential integrity, and queried through multi-dimensional SQL (`CUBE`, window functions, and statistical aggregations).

## Quick Start
### 1. Clone and install
```bash
git clone https://github.com/imang212/NASA_Exoplanets_OLAP.git
cd NASA_Exoplanets_OLAP

python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e .                 # Add ".[dev]" for pytest & ruff
```

### 2. Run the full pipeline
```bash
# 1. Download live NASA TAP snapshots (pscomppars + ps dates) into data/raw/ (idempotent)
exoplanets-fetch
# 2. Build DuckDB warehouse, run FK integrity checks, and export Parquet star schema
exoplanets-build
# 3. Materialize OLAP marts (including CUBE & rolling timeline) and regenerate charts
exoplanets-analyze
# 4. Run star-schema & mart reconciliation tests (requires `pip install -e ".[dev]"`)
pytest -v
```
*(You can also run the scripts directly with `python src/fetch_data.py`, `python src/build_warehouse.py`, and `python src/query_olap_marts.py`. Pass `--force` to `exoplanets-fetch` to refresh upstream snapshots.)*

## Architecture & Data Flow
```text
NASA TAP API (pscomppars)         ──┐
                                    ├──▶ data/raw/ (+ manifest.json SHA-256)
NASA TAP API (ps, default_flag=1) ──┘          │
                                               ▼  src/build_warehouse.py
                                    data/warehouse/exoplanets_olap.duckdb
                                    data/warehouse/facts/fact_exoplanets.parquet
                                    data/warehouse/dimensions/dim_*.parquet
                                               │
                                               ▼  src/query_olap_marts.py
                                    data/marts/*.parquet  +  graphs/*.png
```

### Key Engineering Highlights
* **Idempotent, Reproducible Ingestion:** Fetches live canonical planetary parameters directly from the NASA Exoplanet Archive TAP endpoint (`WHERE default_flag = 1`) with atomic file writes and SHA-256 lineage tracking in `data/raw/manifest.json`.
* **True Kimball Star Schema:** Separates continuous astrophysical measures (`fact_exoplanets`) from low-cardinality, deduplicated lookup dimensions with explicit `sort_order` columns for chronological and physical ordering.
* **Zero `NULL` Foreign Keys:** Missing measurements map to an explicit `Unknown` member (`id = -1`) in every dimension, backed by automated referential-integrity assertions (`0` orphan keys) on every build.
* **Multi-Dimensional OLAP Queries:** Uses DuckDB SQL `GROUP BY CUBE`, cumulative/rolling window functions, Pearson correlation, and variance-explained (η²) metrics across columnar Parquet files.

## Star Schema Design
**Grain:** One row per confirmed exoplanet (`6,400+` rows in `fact_exoplanets` as of the December 2026 NASA TAP snapshot).

<a href="docs/olap_schema_erd.svg">
    <img src="docs/olap_schema_erd.svg" width="900" alt="NASA Exoplanets OLAP Star Schema ERD">
</a>

> For full column definitions, band thresholds, and `-1` (`Unknown`) coverage, see [`docs/OLAP_SCHEMA.md`](docs/OLAP_SCHEMA.md).

### Warehouse Tables
| Table | Type | Rows | Description |
| :--- | :--- | ---: | :--- |
| `fact_exoplanets` | Fact | 6,400+ | Planet identifiers, 9 non-null surrogate FKs, and continuous measures (distance, magnitude, orbital period, Earth mass/radius, insolation, temperature, system counts) |
| `dim_planet_type` | Dimension | 5 | Planet classification derived from NASA Earth radius (`pl_rade`) with mass (`pl_bmasse`) fallback (Gas Giant, Super Earth, Neptune-like, Terrestrial, Unknown) |
| `dim_detection_method` | Dimension | 12 | Astronomical discovery technique (Transit, Radial Velocity, Microlensing, Imaging, etc.) |
| `dim_facility` | Dimension | 70+ | Discovery observatory or space mission (Kepler, TESS, La Silla Observatory, etc.) |
| `dim_mass_category` | Dimension | 6 | Standardized mass bands in Earth masses (M⊕) with `min_earth_mass` / `max_earth_mass` thresholds |
| `dim_distance_category` | Dimension | 5 | Proximity tiers in light years (`<10` to `≥1000 ly`) |
| `dim_orbit_category` | Dimension | 5 | Orbital period classes in days (`<10 d` to `≥1000 d`) |
| `dim_brightness_category` | Dimension | 5 | Host-star apparent magnitude tiers (`<5 mag` to `≥15 mag`) |
| `dim_discovery_era` | Dimension | 5 | Chronological discovery eras (Pre-2000, Early 21st Century, Kepler Era, Modern Era) |
| `dim_date` | Dimension | 400+ | Release date calendar dimension (`YYYYMMDD` surrogate key with year, quarter, month, weekday) |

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
Materialized to `data/marts/olap_discovery_cube.parquet` for instant rollups across discovery eras, detection methods, and planet types:

```sql
SELECT
    COALESCE(de.discovery_era, 'ALL_ERAS') AS discovery_era,
    COALESCE(dm.detection_method, 'ALL_METHODS') AS detection_method,
    COALESCE(dp.planet_type, 'ALL_TYPES') AS planet_type,
    COUNT(*) AS planet_count,
    ROUND(MEDIAN(f.nasa_mass_earth), 2) AS median_mass_earth,
    ROUND(MEDIAN(f.nasa_radius_earth), 2) AS median_radius_earth,
    ROUND(MEDIAN(f.orbital_period_days), 2) AS median_orbit_days
FROM fact_exoplanets f
JOIN dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
GROUP BY CUBE (de.discovery_era, dm.detection_method, dp.planet_type)
ORDER BY planet_count DESC;
```

### Cumulative & Rolling Window Timeline
Materialized to `data/marts/planets_discovery_year_timeline.parquet`:

```sql
WITH yearly AS (
    SELECT discovery_year, COUNT(*) AS num_planets
    FROM fact_exoplanets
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
├── src/
│   ├── fetch_data.py            # Idempotent NASA TAP API ingestion (pscomppars + ps)
│   ├── build_warehouse.py       # Star schema ETL, integrity assertions, Parquet export
│   └── query_olap_marts.py      # OLAP CUBE, window queries, statistics
├── tests/
│   └── test_star_schema.py      # Automated star-schema & mart integrity tests
├── data/                        # Gitignored raw inputs & generated Parquet/DuckDB layers
│   ├── raw/                     # Downloaded CSVs + manifest.json
│   ├── warehouse/
│   │   ├── facts/               # fact_exoplanets.parquet
│   │   └── dimensions/          # dim_*.parquet (9 tables)
│   └── marts/                   # Pre-aggregated analytical Parquet marts
├── docs/
│   ├── scripts/
│   │   └── generate_schema_diagram.py # Introspects DuckDB warehouse to generate ERD & schema docs
│   ├── OLAP_SCHEMA.md           # Full star schema data dictionary
│   ├── olap_schema_erd.svg      # Generated star schema ERD
│   └── ODM25_PoklopPatrik_CZ.pdf
├── graphs/                      # Exported analytical PNG charts
├── pyproject.toml               # Dependencies, package metadata & CLI entry points
└── README.md
```

## Tech Stack
| Layer | Technology |
| :--- | :--- |
| **OLAP Engine** | [DuckDB](https://duckdb.org/) (in-process vectorized SQL engine) |
| **Columnar Storage** | [Apache Parquet](https://parquet.apache.org/) & PyArrow |
| **Ingestion & ETL** | Python 3.10+, `requests` (NASA TAP API) |
| **Analytics & Plotting** | Pandas, NumPy, Matplotlib, Seaborn |
| **Packaging** | `pyproject.toml` (PEP 621) with CLI entry points |

## Data Sources & Acknowledgements
All data is fetched directly from the **NASA Exoplanet Archive** (Caltech IPAC) via its public [TAP API](https://exoplanetarchive.ipac.caltech.edu/docs/TAP/using_tap.html):

* **Planetary Systems Composite Parameters (`pscomppars`):** [Official Table](https://exoplanetarchive.ipac.caltech.edu/cgi-bin/TblView/nph-tblView?app=ExoTbls&config=PSCompPars) — primary canonical catalog (one row per confirmed exoplanet) supplying composite astrophysical and host-star parameters.
* **Planetary Systems (`ps`, `default_flag = 1`):** [Official Table](https://exoplanetarchive.ipac.caltech.edu/cgi-bin/TblView/nph-tblView?app=ExoTbls&config=PS&constraint=default_flag%20%3E0) — default parameter solution metadata (`pl_pubdate`, `releasedate`) used to populate `dim_date`.