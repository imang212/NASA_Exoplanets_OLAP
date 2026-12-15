## Generate ERD / star-schema diagrams for the NASA Exoplanets OLAP warehouse.
# Reads the exported Parquet star schema (data/warehouse) so the diagram always
# reflects the actual tables produced by src/build_warehouse.py.
from __future__ import annotations
import html
import subprocess
from datetime import date
from pathlib import Path

import duckdb

WAREHOUSE_DIR = Path("data/warehouse")
DIMS_DIR = WAREHOUSE_DIR / "dimensions"
FACTS_DIR = WAREHOUSE_DIR / "facts"
DOCS_DIR = Path("docs")

FACT_TABLE = "fact_exoplanets"
FACT_FILE = FACTS_DIR / f"{FACT_TABLE}.parquet"

# Diagram metadata: (table, kind, subtitle)
DIMENSIONS = [
    ("dim_planet_type", "lookup", "Planet composition lookup"),
    ("dim_detection_method", "lookup", "Detection technique lookup"),
    ("dim_facility", "lookup", "Discovery facility lookup"),
    ("dim_mass_category", "category", "Mass bands (Earth masses)"),
    ("dim_distance_category", "category", "Distance bands (light years)"),
    ("dim_orbit_category", "category", "Orbital period bands (days)"),
    ("dim_brightness_category", "category", "Stellar magnitude bands"),
    ("dim_discovery_era", "category", "Discovery time periods"),
    ("dim_date", "date", "Release date calendar"),
]

# (dimension, primary key, foreign key in fact_exoplanets)
RELATIONSHIPS = [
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

LEFT_DIMS = [
    "dim_planet_type",
    "dim_detection_method",
    "dim_facility",
    "dim_mass_category",
    "dim_distance_category",
]

COLORS = {
    "fact": {"header": "#8a4b08", "band": "#ffedcc", "border": "#b7791f", "tag": "#b45309"},
    "lookup": {"header": "#1f4e79", "band": "#dbe9f6", "border": "#2e75b6", "tag": "#1d4ed8"},
    "category": {"header": "#1d5c4f", "band": "#d7efe8", "border": "#2f8f78", "tag": "#0f766e"},
    "date": {"header": "#5b3a7e", "band": "#e9ddf3", "border": "#8b5cf6", "tag": "#6d28d9"},
}


def table_columns(con: duckdb.DuckDBPyConnection, parquet: Path) -> list[tuple[str, str]]:
    """Return [(column_name, column_type), ...] for a Parquet file."""
    df = con.execute(f"DESCRIBE SELECT * FROM '{parquet.as_posix()}'").fetchdf()
    return list(zip(df["column_name"], df["column_type"]))


def table_rows(con: duckdb.DuckDBPyConnection, parquet: Path) -> int:
    return con.execute(f"SELECT COUNT(*) FROM '{parquet.as_posix()}'").fetchone()[0]


def table_label(
    name: str,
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
        f'<FONT COLOR="#ffffff" POINT-SIZE="14"><B>{esc(name)}</B></FONT></TD></TR>',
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


def build_dot(generated_at: str, fact_rows: int) -> str:
    con = duckdb.connect()
    fact_columns = table_columns(con, FACT_FILE)
    fact_label = table_label(
        FACT_TABLE,
        "Fact table · grain: one row per planet",
        fact_columns,
        fact_rows,
        "fact",
        pk="planet_id",
        fks={fk for _, _, fk in RELATIONSHIPS},
    )

    nodes = [f'"{FACT_TABLE}" [label={fact_label}];']
    dim_info: dict[str, tuple[list[tuple[str, str]], int, str]] = {}
    for dim, kind, subtitle in DIMENSIONS:
        parquet = DIMS_DIR / f"{dim}.parquet"
        columns = table_columns(con, parquet)
        rows = table_rows(con, parquet)
        dim_info[dim] = (columns, rows, kind)
        pk = next(pk for d, pk, _ in RELATIONSHIPS if d == dim)
        label = table_label(dim, subtitle, columns, rows, kind, pk=pk, fks=set())
        nodes.append(f'"{dim}" [label={label}];')

    edges = []
    for dim, pk, fk in RELATIONSHIPS:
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
            <TR><TD ALIGN="CENTER"><FONT POINT-SIZE="18"><B>NASA Exoplanets OLAP &#8212; Star Schema</B></FONT></TD></TR>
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


def main() -> None:
    if not FACT_FILE.exists():
        raise FileNotFoundError(f"Missing {FACT_FILE}. Run `python src/build_warehouse.py` first.")
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    fact_rows = table_rows(con, FACT_FILE)
    dot_source = build_dot(date.today().isoformat(), fact_rows)

    png_path = DOCS_DIR / "olap_schema_erd.png"
    #svg_path = DOCS_DIR / "olap_schema_erd.svg"
    render(dot_source, png_path, "png", dpi=150)
    #render(dot_source, svg_path, "svg")
    print(f"[OK] Star schema ERD written to {png_path} ({fact_rows:,} fact rows).")


if __name__ == "__main__":
    main()
