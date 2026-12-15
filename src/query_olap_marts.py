## Query the NASA Exoplanets OLAP star schema, export marts, and generate charts.
from __future__ import annotations
from pathlib import Path
import duckdb
import matplotlib.pyplot as plt
import numpy as np
import seaborn as sns

WAREHOUSE_DIR = Path("data/warehouse")
FACTS_DIR = WAREHOUSE_DIR / "facts"
DIMS_DIR = WAREHOUSE_DIR / "dimensions"
MARTS_DIR = Path("data/marts")
GRAPHS_DIR = Path("graphs")

def connect_warehouse() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB session with views mounted over the Parquet star schema."""
    fact_file = FACTS_DIR / "fact_exoplanets.parquet"
    if not fact_file.exists():
        raise FileNotFoundError(f"Missing {fact_file}. Run `python src/build_warehouse.py` first.")
    con = duckdb.connect()
    con.execute(f"""
        CREATE VIEW fact_exoplanets AS SELECT * FROM '{fact_file.as_posix()}';
        CREATE VIEW dim_planet_type AS SELECT * FROM '{(DIMS_DIR / "dim_planet_type.parquet").as_posix()}';
        CREATE VIEW dim_detection_method AS SELECT * FROM '{(DIMS_DIR / "dim_detection_method.parquet").as_posix()}';
        CREATE VIEW dim_facility AS SELECT * FROM '{(DIMS_DIR / "dim_facility.parquet").as_posix()}';
        CREATE VIEW dim_mass_category AS SELECT * FROM '{(DIMS_DIR / "dim_mass_category.parquet").as_posix()}';
        CREATE VIEW dim_distance_category AS SELECT * FROM '{(DIMS_DIR / "dim_distance_category.parquet").as_posix()}';
        CREATE VIEW dim_orbit_category AS SELECT * FROM '{(DIMS_DIR / "dim_orbit_category.parquet").as_posix()}';
        CREATE VIEW dim_brightness_category AS SELECT * FROM '{(DIMS_DIR / "dim_brightness_category.parquet").as_posix()}';
        CREATE VIEW dim_discovery_era AS SELECT * FROM '{(DIMS_DIR / "dim_discovery_era.parquet").as_posix()}';
        CREATE VIEW dim_date AS SELECT * FROM '{(DIMS_DIR / "dim_date.parquet").as_posix()}';
    """)
    return con

def export_mart(con: duckdb.DuckDBPyConnection, query: str, filename: str):
    """Materialize a query to Parquet inside data/marts/ and return it as a DataFrame."""
    out_path = MARTS_DIR / filename
    con.execute(f"COPY ({query}) TO '{out_path.as_posix()}' (FORMAT PARQUET);")
    return con.execute(f"SELECT * FROM '{out_path.as_posix()}';").df()

def plot_stacked_bar(df_pivot, title: str, xlabel: str, legend_title: str, out_file: Path) -> None:
    fig, ax = plt.subplots(figsize=(16, 9))
    df_pivot.plot(kind="bar", stacked=True, colormap="tab20", width=0.85, ax=ax)
    ax.set_title(title)
    ax.set_xlabel(xlabel)
    ax.set_ylabel("Exoplanet Count")
    ax.tick_params(axis="x", rotation=45)
    ax.legend(title=legend_title, bbox_to_anchor=(1.01, 1), loc="upper left")
    fig.tight_layout()
    fig.savefig(out_file)
    plt.close(fig)

def main() -> None:
    MARTS_DIR.mkdir(parents=True, exist_ok=True)
    GRAPHS_DIR.mkdir(parents=True, exist_ok=True)
    con = connect_warehouse()
    # Sanity check - counts per distance category (joining fact -> dim, ordered physically)
    print("\nCounts per distance category:")
    print(con.execute("""
        SELECT
            dc.distance_category,
            COUNT(*) AS planet_count,
            ROUND(MEDIAN(f.distance_ly), 1) AS median_distance_ly
        FROM fact_exoplanets f
        JOIN dim_distance_category dc ON f.distance_category_id = dc.distance_category_id
        GROUP BY dc.sort_order, dc.distance_category
        ORDER BY dc.sort_order;
    """).df())

    # OLAP CUBE - Era x Detection Method x Planet Type with counts + physical medians
    cube_df = export_mart(
        con,
        """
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
        ORDER BY planet_count DESC
        """,
        "olap_discovery_cube.parquet",
    )
    print(f"\n[OK] Exported OLAP CUBE ({len(cube_df):,} rollup combinations).")

    # Heatmap - Discovery Era x Detection Method (chronologically ordered eras)
    df_era_method = export_mart(
        con,
        """
            SELECT de.sort_order AS era_order, de.discovery_era, dm.detection_method, COUNT(*) AS num_planets
            FROM fact_exoplanets f
            JOIN dim_discovery_era de ON f.discovery_era_id = de.discovery_era_id
            JOIN dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
            WHERE de.discovery_era_id <> -1
            GROUP BY de.sort_order, de.discovery_era, dm.detection_method
            ORDER BY de.sort_order, num_planets DESC
        """,
        "planets_era_detection_method.parquet",
    )
    era_order = (
        df_era_method[["era_order", "discovery_era"]]
        .drop_duplicates()
        .sort_values("era_order")["discovery_era"]
        .tolist()
    )
    pivot_era = df_era_method.pivot(index="detection_method", columns="discovery_era", values="num_planets").reindex(columns=era_order)
    fig, ax = plt.subplots(figsize=(14, 10))
    sns.heatmap(pivot_era, annot=True, fmt=".0f", cmap="coolwarm", ax=ax)
    ax.set_title("Exoplanet Counts by Discovery Era and Detection Method")
    ax.set_xlabel("Discovery Era")
    ax.set_ylabel("Detection Method")
    fig.tight_layout()
    fig.savefig(GRAPHS_DIR / "exoplanet_era_detection_heatmap.png")
    plt.close(fig)

    # Timeline + OLAP Window Functions (yearly count, cumulative total, 3-yr moving average)
    df_timeline = export_mart(
        con,
        """
            WITH yearly AS (
                SELECT discovery_year, COUNT(*) AS num_planets
                FROM fact_exoplanets
                WHERE discovery_year IS NOT NULL
                GROUP BY discovery_year
            )
            SELECT
                discovery_year, num_planets,
                SUM(num_planets) OVER (ORDER BY discovery_year) AS cumulative_planets,
                ROUND(AVG(num_planets) OVER (
                    ORDER BY discovery_year
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
                ), 1) AS rolling_3yr_avg
            FROM yearly
            ORDER BY discovery_year
        """,
        "planets_discovery_year_timeline.parquet",
    )
    fig, ax = plt.subplots(figsize=(14, 8))
    sns.lineplot(data=df_timeline, x="discovery_year", y="num_planets", ax=ax, label="Annual discoveries")
    sns.lineplot(
        data=df_timeline, x="discovery_year", y="rolling_3yr_avg",
        ax=ax, linestyle="--", label="3-year rolling average"
    )
    ax.scatter(df_timeline["discovery_year"], df_timeline["num_planets"], color="red", zorder=5)
    for _, row in df_timeline.iterrows():
        ax.text(
            row["discovery_year"], row["num_planets"] + 15, str(int(row["num_planets"])),
            ha="center", va="bottom", fontsize=9,
        )
    min_yr = int(df_timeline["discovery_year"].min())
    max_yr = int(df_timeline["discovery_year"].max())
    ax.set_xticks(np.arange(min_yr, max_yr + 1, 1))
    ax.tick_params(axis="x", rotation=45)
    ax.set_title("Number of Discovered Exoplanets by Year")
    ax.set_xlabel("Discovery Year")
    ax.set_ylabel("Number of Planets")
    ax.legend()
    fig.tight_layout()
    fig.savefig(GRAPHS_DIR / "exoplanet_discovery_timeline.png")
    plt.close(fig)

    # Stacked bar - Planet Type by Discovery Year
    df_type_yr = export_mart(
        con,
        """
            SELECT f.discovery_year, dp.planet_type, COUNT(*) AS num_planets
            FROM fact_exoplanets f
            JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
            WHERE f.discovery_year IS NOT NULL
            GROUP BY f.discovery_year, dp.planet_type
            ORDER BY f.discovery_year
        """, "exoplanet_planet_type_by_year.parquet",
    )
    plot_stacked_bar(
        df_type_yr.pivot(index="discovery_year", columns="planet_type", values="num_planets").fillna(0),
        "Discovered Exoplanets by Planet Type and Year",
        "Year of Discovery",
        "Planet Type",
        GRAPHS_DIR / "bar_plot_planet_type_by_year.png",
    )

    # Stacked bar - Detection Method by Discovery Year
    df_method_yr = export_mart(
        con,
        """
        SELECT
            f.discovery_year,
            dm.detection_method,
            COUNT(*) AS num_planets
        FROM fact_exoplanets f
        JOIN dim_detection_method dm ON f.detection_method_id = dm.detection_method_id
        WHERE f.discovery_year IS NOT NULL
        GROUP BY f.discovery_year, dm.detection_method
        ORDER BY f.discovery_year
        """,
        "exoplanet_detection_method_by_year.parquet",
    )
    plot_stacked_bar(
        df_method_yr.pivot(index="discovery_year", columns="detection_method", values="num_planets").fillna(0),
        "Discovered Exoplanets by Detection Method and Year",
        "Year of Discovery",
        "Detection Method",
        GRAPHS_DIR / "bar_plot_detection_method_by_year.png",
    )

    # Stacked bar - Distance Category x Planet Type (ordered physically) + Eta-squared
    df_dist_type = export_mart(
        con,
        """
            SELECT dc.sort_order AS dist_order, dc.distance_category, dp.planet_type, COUNT(*) AS num_planets
            FROM fact_exoplanets f
            JOIN dim_distance_category dc ON f.distance_category_id = dc.distance_category_id
            JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
            WHERE dc.distance_category_id <> -1
            GROUP BY dc.sort_order, dc.distance_category, dp.planet_type
            ORDER BY dp.planet_type, dc.sort_order
        """,
        "exoplanet_distance_cat_type_count.parquet",
    )
    dist_order = (
        df_dist_type[["dist_order", "distance_category"]]
        .drop_duplicates()
        .sort_values("dist_order")["distance_category"]
        .tolist()
    )
    plot_stacked_bar(
        df_dist_type.pivot(index="planet_type", columns="distance_category", values="num_planets")
        .fillna(0)
        .reindex(columns=dist_order),
        "Discovered Exoplanets by Distance Category and Planet Type",
        "Planet Type",
        "Distance Category",
        GRAPHS_DIR / "bar_plot_planet_type_distance.png",
    )
    # Valid statistical check for nominal group vs continuous measure - Eta-squared (variance explained)
    eta_dist = con.execute("""
        WITH base AS (
            SELECT dp.planet_type, f.distance_ly
            FROM fact_exoplanets f
            JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
            WHERE f.distance_ly IS NOT NULL AND dp.planet_type_id <> -1
        ),
        overall AS (SELECT AVG(distance_ly) AS grand_mean FROM base),
        grp AS (
            SELECT planet_type, COUNT(*) AS n, AVG(distance_ly) AS grp_mean
            FROM base
            GROUP BY planet_type
        )
        SELECT ROUND(
            (SELECT SUM(n * POW(grp_mean - (SELECT grand_mean FROM overall), 2)) FROM grp)
            / NULLIF((SELECT SUM(POW(distance_ly - (SELECT grand_mean FROM overall), 2)) FROM base), 0),
            4
        ) AS eta_squared
    """).fetchone()[0]
    print(f"Proportion of distance variance explained by planet type (eta²): {eta_dist}")

    # Stacked bar - Distance Category x Brightness Category + valid Pearson correlation
    df_dist_bright = export_mart(
        con,
        """
            SELECT dc.sort_order AS dist_order, dc.distance_category, bc.sort_order AS bright_order, bc.brightness_category, COUNT(*) AS num_planets
            FROM fact_exoplanets f
            JOIN dim_distance_category dc ON f.distance_category_id = dc.distance_category_id
            JOIN dim_brightness_category bc ON f.brightness_category_id = bc.brightness_category_id
            WHERE dc.distance_category_id <> -1 AND bc.brightness_category_id <> -1
            GROUP BY dc.sort_order, dc.distance_category, bc.sort_order, bc.brightness_category
            ORDER BY dc.sort_order, bc.sort_order
        """,
        "exoplanet_distance_cat_brightness_cat_count.parquet",
    )
    bright_order = (
        df_dist_bright[["bright_order", "brightness_category"]]
        .drop_duplicates()
        .sort_values("bright_order")["brightness_category"]
        .tolist()
    )
    plot_stacked_bar(
        df_dist_bright.pivot(index="distance_category", columns="brightness_category", values="num_planets")
        .fillna(0)
        .reindex(index=dist_order, columns=bright_order),
        "Discovered Exoplanets by Distance Category and Brightness Category",
        "Distance Category",
        "Brightness",
        GRAPHS_DIR / "bar_plot_planet_distance_brightness.png",
    )

    # Stacked bar - Planet Type x Orbital Period Category (ordered physically)
    df_type_orbit = export_mart(
        con,
        """
        SELECT
            dp.planet_type,
            oc.sort_order AS orbit_order,
            oc.period_class,
            COUNT(*) AS num_planets
        FROM fact_exoplanets f
        JOIN dim_planet_type dp ON f.planet_type_id = dp.planet_type_id
        JOIN dim_orbit_category oc ON f.orbit_category_id = oc.orbit_category_id
        WHERE oc.orbit_category_id <> -1
        GROUP BY dp.planet_type, oc.sort_order, oc.period_class
        ORDER BY dp.planet_type, oc.sort_order
        """,
        "exoplanet_planet_type_orbit_period_count.parquet",
    )
    orbit_order = (
        df_type_orbit[["orbit_order", "period_class"]]
        .drop_duplicates()
        .sort_values("orbit_order")["period_class"]
        .tolist()
    )
    plot_stacked_bar(
        df_type_orbit.pivot(index="planet_type", columns="period_class", values="num_planets")
        .fillna(0)
        .reindex(columns=orbit_order),
        "Discovered Exoplanets by Planet Type and Orbital Period Category",
        "Planet Type",
        "Orbital Period Category",
        GRAPHS_DIR / "bar_plot_planet_type_orbit_period.png",
    )

    con.close()
    print(f"[OK] All marts written to {MARTS_DIR}/ and charts saved to {GRAPHS_DIR}/.")

if __name__ == "__main__":
    main()