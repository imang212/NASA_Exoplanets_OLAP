"""Generate ERD / star-schema SVG diagram for the NASA Exoplanets OLAP warehouse.
Introspects the dbt-managed DuckDB schemas (`marts` and `seeds`) so the diagram
always reflects the live star schema produced by `dbt build`.
"""
from __future__ import annotations
import argparse
import html
import os
import subprocess
from pathlib import Path
import duckdb

DEFAULT_DUCKDB_PATH = Path("data/warehouse/exoplanets_olap.duckdb")
DOCS_DIR = Path("docs")
FACT_SCHEMA = "marts"
FACT_TABLE = "fact_exoplanets"

# Diagram metadata: (schema, table, kind, subtitle)
DIMENSIONS: list[tuple[str, str, str, str]] = [
    ("marts", "dim_planet_type", "lookup", "Planet composition lookup"),
    ("marts", "dim_detection_method", "lookup", "Detection technique lookup"),
    ("marts", "dim_facility", "lookup", "Discovery facility lookup"),
    ("seeds", "dim_mass_category", "category", "Mass bands (Earth masses)"),
    ("seeds", "dim_distance_category", "category", "Distance bands (light years)"),
    ("seeds", "dim_orbit_category", "category", "Orbital period bands (days)"),
    ("seeds", "dim_brightness_category", "category", "Stellar magnitude bands"),
    ("seeds", "dim_discovery_era", "category", "Discovery time periods"),
    ("marts", "dim_date", "date", "Release date calendar"),
]
# (dimension, primary key, foreign key in fact_exoplanets)
RELATIONSHIPS: list[tuple[str, str, str]] = [
    ("dim_planet_type", "planet_type_id", "planet_type_id"),
    ("dim_detection_method", "detection_method_id", "detection_method_id"),
    ("dim_facility", "facility_id", "facility_id"),
    ("dim_mass_category", "mass_category_id", "mass_category_id"),
    ("dim_distance_category", "distance_category_id", "distance_category_id"),
    ("dim_orbit_category", "orbit_category_id", "orbit_category_id"),
    ("dim_brightness_category", "brightness_category_id", "brightness_category_id"),
    ("dim_discovery_era", "discovery_era_id", "discovery_era_id"),
    ("dim_date", "date_id", "release_date_id"),
]
LEFT_DIMS = {
    "dim_planet_type",
    "dim_detection_method",
    "dim_facility",
    "dim_mass_category",
    "dim_distance_category",
}
COLORS = {
    "fact": {"header": "#8a4b08", "band": "#ffedcc", "border": "#b7791f", "tag": "#b45309"},
    "lookup": {"header": "#1f4e79", "band": "#dbe9f6", "border": "#2e75b6", "tag": "#1d4ed8"},
    "category": {"header": "#1d5c4f", "band": "#d7efe8", "border": "#2f8f78", "tag": "#0f766e"},
    "date": {"header": "#5b3a7e", "band": "#e9ddf3", "border": "#8b5cf6", "tag": "#6d28d9"},
}

def table_columns(
    con: duckdb.DuckDBPyConnection, schema: str, table: str
) -> list[tuple[str, str]]:
    """Return [(column_name, column_type), ...] for a DuckDB table."""
    rows = con.execute(f"DESCRIBE {schema}.{table}").fetchall()
    return [(str(row[0]), str(row[1])) for row in rows]

def table_rows(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> int:
    result = con.execute(f"SELECT COUNT(*) FROM {schema}.{table}").fetchone()
    return int(result[0]) if result else 0

def table_label(
    title: str,
    subtitle: str,
    columns: list[tuple[str, str]],
    row_count: int,
    kind: str,
    pk: str | None,
    fks: set[str],
) -> str:
    c = COLORS[kind]
    esc = html.escape
    rows = [
        f'<TR><TD COLSPAN="3" ALIGN="LEFT" BGCOLOR="{c["header"]}">'
        f'<FONT COLOR="#ffffff" POINT-SIZE="14"><B>{esc(title)}</B></FONT></TD></TR>',
        f'<TR><TD COLSPAN="3" ALIGN="LEFT" BGCOLOR="{c["band"]}">'
        f'<FONT POINT-SIZE="9" COLOR="#333333">{esc(subtitle)} &#183; {row_count:,} rows</FONT></TD></TR>',
    ]
    for col, col_type in columns:
        if col == pk:
            tag, tag_color = "PK", c["tag"]
        elif col in fks:
            tag, tag_color = "FK", "#b45309"
        else:
            tag, tag_color = "", "#000000"
        tag_html = f'<FONT POINT-SIZE="8" COLOR="{tag_color}"><B>{tag}</B></FONT>' if tag else ""
        rows.append(
            "<TR>"
            f'<TD ALIGN="CENTER" BGCOLOR="#f4f4f4" WIDTH="26">{tag_html}</TD>'
            f'<TD ALIGN="LEFT"><FONT POINT-SIZE="10">{esc(col)}</FONT></TD>'
            f'<TD ALIGN="LEFT"><FONT POINT-SIZE="9" COLOR="#666666">{esc(col_type)}</FONT></TD>'
            "</TR>"
        )
    return (
        f'<<TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0" CELLPADDING="4" '
        f'COLOR="{c["border"]}" BGCOLOR="#ffffff">'
        + "".join(rows)
        + "</TABLE>>"
    )

def build_dot(con: duckdb.DuckDBPyConnection, fact_rows: int) -> str:
    fact_columns = table_columns(con, FACT_SCHEMA, FACT_TABLE)
    fact_label = table_label(
        f"{FACT_SCHEMA}.{FACT_TABLE}",
        "Incremental fact table · grain: one row per planet",
        fact_columns,
        fact_rows,
        "fact",
        pk="planet_id",
        fks={fk for _, _, fk in RELATIONSHIPS},
    )

    nodes = [f'"{FACT_TABLE}" [label={fact_label}];']
    for schema, dim, kind, subtitle in DIMENSIONS:
        columns = table_columns(con, schema, dim)
        rows = table_rows(con, schema, dim)
        pk = next(pk for d, pk, _ in RELATIONSHIPS if d == dim)
        label = table_label(f"{schema}.{dim}", subtitle, columns, rows, kind, pk=pk, fks=set())
        nodes.append(f'"{dim}" [label={label}];')

    edges = []
    for dim, _pk, fk in RELATIONSHIPS:
        # Left-hand dimensions rank before the fact; right-hand dimensions after it.
        # dir=back keeps the arrowhead pointing at the fact (FK -> PK) on both sides.
        if dim in LEFT_DIMS:
            edges.append(
                f'"{dim}" -> "{FACT_TABLE}" [dir="forward", label="{fk}", '
                'fontsize="9", fontcolor="#555555", color="#8a8a8a", penwidth="1.2"];'
            )
        else:
            edges.append(
                f'"{FACT_TABLE}" -> "{dim}" [dir="back", label="{fk}", '
                'fontsize="9", fontcolor="#555555", color="#8a8a8a", penwidth="1.2"];'
            )

    return f"""digraph olap_star_schema {{
    graph [
        rankdir="LR",
        splines="true",
        nodesep="0.45",
        ranksep="1.1",
        pad="0.4",
        bgcolor="#ffffff",
        fontname="DejaVu Sans",
        fontsize="18",
        labelloc="t",
        labeljust="c",
        label=<<TABLE BORDER="0" CELLBORDER="0" CELLSPACING="0" CELLPADDING="0">
            <TR><TD ALIGN="CENTER"><FONT POINT-SIZE="18"><B>NASA Exoplanets OLAP Star Schema ERD</B></FONT></TD></TR>
        </TABLE>>
    ];
    node [shape="plain", fontname="DejaVu Sans"];
    edge [fontname="DejaVu Sans"];
    {chr(10).join(nodes)}
    {chr(10).join(edges)}
}}
"""

def render(dot_source: str, output: Path, fmt: str, dpi: int | None = None) -> None:
    cmd = ["dot", f"-T{fmt}", "-o", str(output)]
    if dpi:
        cmd.append(f"-Gdpi={dpi}")
    subprocess.run(cmd, input=dot_source, text=True, check=True)

def parse_args() -> argparse.Namespace:
    default_db = os.getenv("DUCKDB_PATH", str(DEFAULT_DUCKDB_PATH))
    parser = argparse.ArgumentParser(
        description="Generate star-schema ERD SVG from the dbt-duckdb warehouse."
    )
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        default=Path(default_db),
        help=f"Path to DuckDB database (default: {default_db}).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DOCS_DIR / "olap_schema_erd.svg",
        help="Output SVG file path (default: docs/olap_schema_erd.svg).",
    )
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    db_path: Path = args.duckdb_path
    if not db_path.exists():
        raise FileNotFoundError(
            f"Missing DuckDB warehouse at {db_path}. "
            "Run `exoplanets-ingest --source tap` and "
            "`dbt build --project-dir dbt --profiles-dir dbt` first."
        )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path), read_only=True) as con:
        try:
            fact_rows = table_rows(con, FACT_SCHEMA, FACT_TABLE)
            dot_source = build_dot(con, fact_rows)
        except duckdb.CatalogException as exc:
            raise RuntimeError(
                f"Expected dbt tables not found in {db_path}. "
                "Run `dbt build --project-dir dbt --profiles-dir dbt` first."
            ) from exc
    render(dot_source, args.output, "svg")
    print(f"[OK] Star schema ERD written to {args.output} ({fact_rows:,} fact rows).")

if __name__ == "__main__":
    main()