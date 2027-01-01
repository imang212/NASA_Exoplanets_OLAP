"""Generate analytical charts from DuckDB or Parquet OLAP marts."""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

DEFAULT_DB_PATH = Path("data/warehouse/exoplanets_olap.duckdb")
DEFAULT_MARTS_DIR = Path("data/marts")
DEFAULT_GRAPHS_DIR = Path("graphs")

ANALYTICS_TABLES = [
    "mart_olap_discovery_cube",
    "mart_discovery_timeline",
    "mart_era_detection_method",
    "mart_planet_type_by_year",
    "mart_detection_method_by_year",
    "mart_distance_type_count",
    "mart_distance_brightness_count",
    "mart_type_orbit_period_count",
]


def load_mart(
    name: str,
    con: duckdb.DuckDBPyConnection | None,
    marts_dir: Path,
    source: str,
    export_parquet: bool,
) -> pd.DataFrame:
    if source == "duckdb":
        assert con is not None
        df = con.execute(f"SELECT * FROM analytics.{name}").df()
        if export_parquet:
            marts_dir.mkdir(parents=True, exist_ok=True)
            out_path = marts_dir / f"{name}.parquet"
            con.execute(f"COPY analytics.{name} TO '{out_path.as_posix()}' (FORMAT PARQUET);")
        return df

    parquet_path = marts_dir / f"{name}.parquet"
    if not parquet_path.exists():
        raise FileNotFoundError(f"Missing Parquet mart: {parquet_path}")
    return pd.read_parquet(parquet_path)


def plot_stacked_bar(
    df_pivot: pd.DataFrame,
    title: str,
    xlabel: str,
    legend_title: str,
    out_file: Path,
) -> None:
    if df_pivot.empty:
        return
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


def generate_charts(
    db_path: Path | None = None,
    marts_dir: Path = DEFAULT_MARTS_DIR,
    graphs_dir: Path = DEFAULT_GRAPHS_DIR,
    source: str = "duckdb",
    export_parquet: bool = False,
) -> None:
    graphs_dir.mkdir(parents=True, exist_ok=True)
    con: duckdb.DuckDBPyConnection | None = None
    if source == "duckdb":
        target_db = Path(db_path or os.environ.get("DUCKDB_PATH", DEFAULT_DB_PATH))
        if not target_db.exists():
            raise FileNotFoundError(
                f"Missing DuckDB database: {target_db}. Run `exoplanets-ingest` and `dbt build` first."
            )
        con = duckdb.connect(str(target_db), read_only=not export_parquet)
    try:
        marts = {
            name: load_mart(name, con, marts_dir, source, export_parquet)
            for name in ANALYTICS_TABLES
        }
        # 1. Heatmap - Discovery Era x Detection Method
        df_era = marts["mart_era_detection_method"]
        if not df_era.empty:
            era_order = (
                df_era[["era_order", "discovery_era"]]
                .drop_duplicates()
                .sort_values("era_order")["discovery_era"]
                .tolist()
            )
            pivot_era = df_era.pivot(
                index="detection_method", columns="discovery_era", values="num_planets"
            ).reindex(columns=era_order)
            fig, ax = plt.subplots(figsize=(14, 10))
            sns.heatmap(pivot_era, annot=True, fmt=".0f", cmap="coolwarm", ax=ax)
            ax.set_title("Exoplanet Counts by Discovery Era and Detection Method")
            ax.set_xlabel("Discovery Era")
            ax.set_ylabel("Detection Method")
            fig.tight_layout()
            fig.savefig(graphs_dir / "exoplanet_era_detection_heatmap.png")
            plt.close(fig)
        # 2. Discovery Timeline + 3-year rolling average
        df_timeline = marts["mart_discovery_timeline"]
        if not df_timeline.empty:
            fig, ax = plt.subplots(figsize=(14, 8))
            sns.lineplot(
                data=df_timeline, x="discovery_year", y="num_planets", ax=ax, label="Annual discoveries"
            )
            sns.lineplot(
                data=df_timeline,
                x="discovery_year",
                y="rolling_3yr_avg",
                ax=ax,
                linestyle="--",
                label="3-year rolling average",
            )
            ax.scatter(
                df_timeline["discovery_year"], df_timeline["num_planets"], color="red", zorder=5
            )
            y_offset = max(df_timeline["num_planets"].max() * 0.02, 0.2)
            for _, row in df_timeline.iterrows():
                ax.text(
                    row["discovery_year"],
                    row["num_planets"] + y_offset,
                    str(int(row["num_planets"])),
                    ha="center",
                    va="bottom",
                    fontsize=9,
                )
            min_yr = int(df_timeline["discovery_year"].min())
            max_yr = int(df_timeline["discovery_year"].max())
            step = 1 if (max_yr - min_yr) <= 40 else 2
            ax.set_xticks(np.arange(min_yr, max_yr + 1, step))
            ax.tick_params(axis="x", rotation=45)
            ax.set_title("Number of Discovered Exoplanets by Year")
            ax.set_xlabel("Discovery Year")
            ax.set_ylabel("Number of Planets")
            ax.legend()
            fig.tight_layout()
            fig.savefig(graphs_dir / "exoplanet_discovery_timeline.png")
            plt.close(fig)
        # 3. Stacked bar - Planet Type by Year
        df_type_yr = marts["mart_planet_type_by_year"]
        if not df_type_yr.empty:
            plot_stacked_bar(
                df_type_yr.pivot(
                    index="discovery_year", columns="planet_type", values="num_planets"
                ).fillna(0),
                "Discovered Exoplanets by Planet Type and Year",
                "Year of Discovery",
                "Planet Type",
                graphs_dir / "bar_plot_planet_type_by_year.png",
            )
        # 4. Stacked bar - Detection Method by Year
        df_method_yr = marts["mart_detection_method_by_year"]
        if not df_method_yr.empty:
            plot_stacked_bar(
                df_method_yr.pivot(
                    index="discovery_year", columns="detection_method", values="num_planets"
                ).fillna(0),
                "Discovered Exoplanets by Detection Method and Year",
                "Year of Discovery",
                "Detection Method",
                graphs_dir / "bar_plot_detection_method_by_year.png",
            )
        # 5. Stacked bar - Distance Category x Planet Type
        df_dist_type = marts["mart_distance_type_count"]
        dist_order: list[str] = []
        if not df_dist_type.empty:
            dist_order = (
                df_dist_type[["dist_order", "distance_category"]]
                .drop_duplicates()
                .sort_values("dist_order")["distance_category"]
                .tolist()
            )
            plot_stacked_bar(
                df_dist_type.pivot(
                    index="planet_type", columns="distance_category", values="num_planets"
                )
                .fillna(0)
                .reindex(columns=dist_order),
                "Discovered Exoplanets by Distance Category and Planet Type",
                "Planet Type",
                "Distance Category",
                graphs_dir / "bar_plot_planet_type_distance.png",
            )
        # 6. Stacked bar - Distance Category x Brightness Category
        df_dist_bright = marts["mart_distance_brightness_count"]
        if not df_dist_bright.empty:
            bright_order = (
                df_dist_bright[["bright_order", "brightness_category"]]
                .drop_duplicates()
                .sort_values("bright_order")["brightness_category"]
                .tolist()
            )
            row_order = dist_order or (
                df_dist_bright[["dist_order", "distance_category"]]
                .drop_duplicates()
                .sort_values("dist_order")["distance_category"]
                .tolist()
            )
            plot_stacked_bar(
                df_dist_bright.pivot(
                    index="distance_category", columns="brightness_category", values="num_planets"
                )
                .fillna(0)
                .reindex(index=row_order, columns=bright_order)
                .dropna(how="all"),
                "Discovered Exoplanets by Distance Category and Brightness Category",
                "Distance Category",
                "Brightness",
                graphs_dir / "bar_plot_planet_distance_brightness.png",
            )
        # 7. Stacked bar - Planet Type x Orbital Period Category
        df_type_orbit = marts["mart_type_orbit_period_count"]
        if not df_type_orbit.empty:
            orbit_order = (
                df_type_orbit[["orbit_order", "period_class"]]
                .drop_duplicates()
                .sort_values("orbit_order")["period_class"]
                .tolist()
            )
            plot_stacked_bar(
                df_type_orbit.pivot(
                    index="planet_type", columns="period_class", values="num_planets"
                )
                .fillna(0)
                .reindex(columns=orbit_order),
                "Discovered Exoplanets by Planet Type and Orbital Period Category",
                "Planet Type",
                "Orbital Period Category",
                graphs_dir / "bar_plot_planet_type_orbit_period.png",
            )
        print(f"[OK] Charts saved to {graphs_dir}/ ({len(marts)} marts read from {source}).")
    finally:
        if con is not None:
            con.close()

def main() -> None:
    parser = argparse.ArgumentParser(description="Plot charts from dbt OLAP analytics marts.")
    parser.add_argument(
        "--source",
        choices=("duckdb", "parquet"),
        default="duckdb",
        help="Read marts from DuckDB analytics schema or Parquet files.",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=None,
        help="Path to DuckDB database (defaults to DUCKDB_PATH or data/warehouse/exoplanets_olap.duckdb).",
    )
    parser.add_argument(
        "--marts-dir",
        type=Path,
        default=DEFAULT_MARTS_DIR,
        help="Directory for Parquet mart files (default: data/marts).",
    )
    parser.add_argument(
        "--graphs-dir",
        type=Path,
        default=DEFAULT_GRAPHS_DIR,
        help="Output directory for PNG charts (default: graphs).",
    )
    parser.add_argument(
        "--export-parquet",
        action="store_true",
        help="Also export analytics marts to Parquet inside --marts-dir when reading from DuckDB.",
    )
    args = parser.parse_args()
    generate_charts(
        db_path=args.db_path,
        marts_dir=args.marts_dir,
        graphs_dir=args.graphs_dir,
        source=args.source,
        export_parquet=args.export_parquet,
    )


if __name__ == "__main__":
    main()
