# NASA Exoplanets OLAP — Database Schema
Star-schema data warehouse for confirmed exoplanets, built with **DuckDB** and stored as
**Apache Parquet**. This document is generated from the actual warehouse files in
`data/warehouse/` (fact grain: **one row per planet**, **6400+ planets**).

<a href="olap_schema_erd.svg">
    <img src="olap_schema_erd.svg" width="900" alt="NASA Exoplanets OLAP Star Schema ERD">
</a>

> Regenerate both images with `python docs/scripts/generate_schema_diagram.py`.

## 1. Design overview
| Layer | Location | Description |
| :--- | :--- | :--- |
| Raw | `data/raw/` | NASA Exoplanet Archive TAP snapshots (`pscomppars` + `ps` dates, CSV) |
| Warehouse | `data/warehouse/` | DuckDB database + Parquet star schema |
| Facts | `data/warehouse/facts/` | `fact_exoplanets.parquet` |
| Dimensions | `data/warehouse/dimensions/` | 9 conformed dimensions |
| Marts | `data/marts/` | Pre-aggregated OLAP results (cubes, heatmaps, timelines)

The model follows **Kimball dimensional modelling**:
* A single **fact table** (`fact_exoplanets`) holds the planet grain, 9 foreign keys and 10 numeric measures.
* **Dimensions** are denormalized, low-cardinality lookup tables with integer surrogate keys.
* Every dimension contains a dedicated **Unknown member with key `-1`**, so the fact table has
  **no NULL foreign keys** and every fact row joins to every dimension.
* Measures may be NULL (not measured by NASA); they are **not** replaced by zeros.
* Category dimensions carry `sort_order` (and min/max bounds) so reports can order bands
  physically instead of alphabetically.

### 1.1 Entity relationships
Each dimension is on the **1 side**; `fact_exoplanets` is on the **many side**.

| Dimension | Primary key | Foreign key in fact | Cardinality |
| :--- | :--- | :--- | :--- |
| `dim_planet_type` | `planet_type_id` | `planet_type_id` | 1 : N |
| `dim_detection_method` | `detection_method_id` | `detection_method_id` | 1 : N |
| `dim_facility` | `facility_id` | `facility_id` | 1 : N |
| `dim_mass_category` | `mass_category_id` | `mass_category_id` | 1 : N |
| `dim_distance_category` | `distance_category_id` | `distance_category_id` | 1 : N |
| `dim_orbit_category` | `orbit_category_id` | `orbit_category_id` | 1 : N |
| `dim_brightness_category` | `brightness_category_id` | `brightness_category_id` | 1 : N |
| `dim_discovery_era` | `discovery_era_id` | `discovery_era_id` | 1 : N |
| `dim_date` | `date_id` | `release_date_id` | 1 : N |

> Note: `dim_date` connects through **`release_date_id`** (NASA publication/release date),
> while discovery time is modelled separately by `discovery_year` and `dim_discovery_era`.

## 2. Fact table — `fact_exoplanets`
**Grain:** one row per confirmed planet from the Kaggle catalogue, enriched with NASA data.
**Rows:** 6400+.

| Column | Type | Role | Description |
| :--- | :--- | :--- | :--- |
| `planet_id` | BIGINT | PK | Surrogate planet key (row number ordered by planet name) |
| `planet_name` | VARCHAR | Degenerate | Planet name (e.g. `51 Peg b`) |
| `hostname` | VARCHAR | Degenerate | Host star name from NASA |
| `discovery_year` | INTEGER | Degenerate | Year of discovery |
| `planet_type_id` | BIGINT | FK | → `dim_planet_type` |
| `detection_method_id` | BIGINT | FK | → `dim_detection_method` |
| `facility_id` | BIGINT | FK | → `dim_facility` |
| `mass_category_id` | INTEGER | FK | → `dim_mass_category` |
| `distance_category_id` | INTEGER | FK | → `dim_distance_category` |
| `orbit_category_id` | INTEGER | FK | → `dim_orbit_category` |
| `brightness_category_id` | INTEGER | FK | → `dim_brightness_category` |
| `discovery_era_id` | INTEGER | FK | → `dim_discovery_era` |
| `release_date_id` | INTEGER | FK | → `dim_date` (NASA release date) |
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

Category assignments are computed once during staging (no float joins at query time):
* Planet types are derived from `nasa_radius_earth` (`pl_rade`) with `nasa_mass_earth` (`pl_bmasse`) fallback.
* Mass, distance, orbit, and brightness bands use composite `pscomppars` measures.
* Era bands use `discovery_year` (`disc_year`).

## 3. Dimensions
### 3.1 `dim_planet_type` — 5 rows
Planet composition derived from NASA `pscomppars` radius (`pl_rade`), falling back to Earth mass (`pl_bmasse`) when radius is unavailable:
* **Terrestrial:** `< 1.25 R⊕` (or `< 2 M⊕`)
* **Super Earth:** `1.25 – 2.0 R⊕` (or `2 – 10 M⊕`)
* **Neptune-like:** `2.0 – 6.0 R⊕` (or `10 – 50 M⊕`)
* **Gas Giant:** `≥ 6.0 R⊕` (or `≥ 50 M⊕`)
* **Unknown (`-1`):** both radius and mass are missing

| Column | Type | Key |
| :--- | :--- | :--- |
| `planet_type_id` | BIGINT | PK |
| `planet_type` | VARCHAR | |

Members: `Unknown (-1)`, `Gas Giant`, `Neptune-like`, `Super Earth`, `Terrestrial`.

### 3.2 `dim_detection_method` — 12 rows
Detection technique lookup.

| Column | Type | Key |
| :--- | :--- | :--- |
| `detection_method_id` | BIGINT | PK |
| `detection_method` | VARCHAR | |

Members include `Transit`, `Radial Velocity`, `Microlensing`, `Direct Imaging`,
`Astrometry`, `Pulsar Timing`, `Transit Timing Variations`, and `Unknown (-1)`.

### 3.3 `dim_facility` — 74 rows
etection technique lookup.

| Column | Type | Key |
| :--- | :--- | :--- |
| `detection_method_id` | BIGINT | PK |
| `detection_method` | VARCHAR | |

Members include `Transit`, `Radial Velocity`, `Microlensing`, `Imaging`,
`Astrometry`, `Pulsar Timing`, `Transit Timing Variations`, and `Unknown (-1)`.

### 3.4 `dim_mass_category` — 6 rows
Fixed mass bands, including range bounds for drill-down.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `mass_category_id` | INTEGER | PK | |
| `mass_code` | VARCHAR | | Stable code used during staging |
| `mass_category` | VARCHAR | | Human-readable band label |
| `sort_order` | INTEGER | | Physical ordering (0 = Unknown) |
| `min_earth_mass` | DECIMAL(4,1) | | Inclusive lower bound (M⊕) |
| `max_earth_mass` | DECIMAL(4,1) | | Exclusive upper bound (M⊕), NULL = open-ended |

| ID | Code | Category | Range (M⊕) |
| :--- | :--- | :--- | :--- |
| -1 | `UNKNOWN` | Unknown | — |
| 1 | `SUB_EARTH_EARTH` | Earth / Sub-Earth | < 2 |
| 2 | `SUPER_EARTH` | Super-Earth | 2 – 10 |
| 3 | `NEPTUNE_LIKE` | Neptune-like | 10 – 50 |
| 4 | `SATURN_JUPITER` | Gas Giant | 50 – 300 |
| 5 | `SUPER_JUPITER` | Super-Jupiter | ≥ 300 |

### 3.5 `dim_distance_category` — 5 rows

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `distance_category_id` | INTEGER | PK | |
| `distance_code` | VARCHAR | | Stable code |
| `distance_category` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering |
| `min_ly` | DECIMAL(5,1) | | Inclusive lower bound (ly) |
| `max_ly` | DECIMAL(5,1) | | Exclusive upper bound (ly), NULL = open-ended |

Members: Unknown (-1), Very Close (<10 ly), Close (10–100 ly), Medium (100–1000 ly), Far (≥1000 ly).

### 3.6 `dim_orbit_category` — 5 rows

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `orbit_category_id` | INTEGER | PK | |
| `orbit_code` | VARCHAR | | Stable code |
| `period_class` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering |
| `min_days` | DECIMAL(5,1) | | Inclusive lower bound (days) |
| `max_days` | DECIMAL(5,1) | | Exclusive upper bound (days), NULL = open-ended |

Members: Unknown (-1), Very Short (<10 d), Short (10–100 d), Moderate (100–1000 d), Long (≥1000 d).

### 3.7 `dim_brightness_category` — 5 rows

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `brightness_category_id` | INTEGER | PK | |
| `brightness_code` | VARCHAR | | Stable code |
| `brightness_category` | VARCHAR | | Band label |
| `sort_order` | INTEGER | | Physical ordering |
| `min_mag` | DECIMAL(3,1) | | Inclusive lower bound (mag) |
| `max_mag` | DECIMAL(3,1) | | Exclusive upper bound (mag), NULL = open-ended |

Members: Unknown (-1), Very Bright (<5 mag), Bright (5–10 mag), Dim (10–15 mag), Very Dim (≥15 mag).

### 3.8 `dim_discovery_era` — 5 rows
Discovery periods used for roll-ups and heatmaps.

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `discovery_era_id` | INTEGER | PK | |
| `era_code` | VARCHAR | | Stable code |
| `discovery_era` | VARCHAR | | Era label |
| `sort_order` | INTEGER | | Physical ordering |
| `start_year` | INTEGER | | Inclusive start year, NULL = open-ended |
| `end_year` | INTEGER | | Inclusive end year, NULL = open-ended |

Members: Unknown (-1), Pre-2000 (→1999), Early 21st Century (2000–2009),
Kepler Era (2010–2019), Modern Era (2020+).

### 3.9 `dim_date` — 433 rows
Calendar dimension over NASA release dates (<DISTINCT_DATES> distinct dates + Unknown).

| Column | Type | Key | Description |
| :--- | :--- | :--- | :--- |
| `date_id` | INTEGER | PK | `YYYYMMDD` integer, `-1` for Unknown |
| `date` | DATE | | Calendar date |
| `year` | INTEGER | | Year |
| `quarter` | INTEGER | | Quarter (1–4) |
| `month` | INTEGER | | Month (1–12) |
| `month_name` | VARCHAR | | Full English month name |
| `day` | INTEGER | | Day of month |
| `weekday_name` | VARCHAR | | Full English weekday name |

Date range: **2014-05-14 → 2026-12-10**.

## 4. Unknown-member coverage
Foreign keys are never NULL. The table below shows how many fact rows fall back to the
`-1` Unknown member (as of the December 2026 NASA TAP snapshot):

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

Using NASA `pscomppars` composite parameters significantly reduces missing mass and radius
values compared to single-solution tables; filter with a `WHERE` clause (e.g.,
`WHERE nasa_mass_earth IS NOT NULL`) whenever an exact continuous measurement is required.

## Referential integrity
`src/build_warehouse.py` asserts that every non-Unknown foreign key exists in its dimension.
The build fails if any orphan row is found:

```sql
SELECT COUNT(*)
FROM fact_exoplanets f
LEFT JOIN dim_planet_type d ON f.planet_type_id = d.planet_type_id
WHERE d.planet_type_id IS NULL;
-- expected: 0
```

The same check runs for all 9 relationships.

## 6. OLAP usage examples
```sql
-- Roll-up: planets per discovery era and detection method
SELECT de.discovery_era, dm.detection_method, COUNT(*) AS planets
FROM fact_exoplanets f
JOIN dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
WHERE de.discovery_era_id <> -1
GROUP BY de.discovery_era, dm.detection_method
ORDER BY planets DESC;

-- Slice + dice: nearby, massive planets discovered since 2010
SELECT f.planet_name, f.distance_ly, f.nasa_mass_earth
FROM fact_exoplanets f
JOIN dim_distance_category dc ON f.distance_category_id = dc.distance_category_id
WHERE dc.distance_code IN ('VERY_CLOSE', 'CLOSE')
  AND f.discovery_year >= 2010
  AND f.nasa_mass_earth >= 50
ORDER BY f.nasa_mass_earth DESC;

-- Full cube: era × method × planet type
SELECT
    de.discovery_era, dm.detection_method, dp.planet_type,
    COUNT(*) AS planet_count,
    ROUND(MEDIAN(f.nasa_mass_earth), 2) AS median_mass_earth
FROM fact_exoplanets f
JOIN dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
JOIN dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
GROUP BY CUBE (de.discovery_era, dm.detection_method, dp.planet_type);
```

Pre-computed versions of the cube and chart datasets live in `data/marts/`
(see `src/query_olap_marts.py`).


## 7. Physical layout & rebuild
```plaintext
data/
├── raw/                                  # NASA TAP CSV snapshots + manifest.json
└── warehouse/
    ├── exoplanets_olap.duckdb            # DuckDB database
    ├── facts/
    │   └── fact_exoplanets.parquet       # 6400+ rows
    └── dimensions/
        ├── dim_planet_type.parquet       # 5 rows
        ├── dim_detection_method.parquet  # 12 rows
        ├── dim_facility.parquet          # 74 rows
        ├── dim_mass_category.parquet     # 6 rows
        ├── dim_distance_category.parquet # 5 rows
        ├── dim_orbit_category.parquet    # 5 rows
        ├── dim_brightness_category.parquet # 5 rows
        ├── dim_discovery_era.parquet     # 5 rows
        └── dim_date.parquet              # 433 rows
```

```bash
# 1. Download / refresh live NASA TAP snapshots
exoplanets-fetch --force
# 2. Build the star schema (DuckDB + Parquet) and run integrity checks
python src/build_warehouse.py
# 3. Regenerate marts and charts
python src/query_olap_marts.py
# 4. Generate ERD Schema
python docs/scripts/generate_schema_diagram.py
# 5. Validate schema contracts and mart reconciliation
pytest -v
```

### Legacy objects
The DuckDB file may still contain `exoplanets` and `dim_stellar_type` from an earlier
iteration of the pipeline. They are **not** part of the current star schema, are not written
to `data/warehouse/dimensions/`, and are intentionally excluded from the ERD. Only the
`fact_exoplanets` + 9-dimension model above is current.
