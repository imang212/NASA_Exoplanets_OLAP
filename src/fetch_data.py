"""Idempotent raw data ingestion for the NASA Exoplanets OLAP warehouse."""
from __future__ import annotations
import argparse
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
import kagglehub
import requests

RAW_DIR = Path("data/raw")
MANIFEST_PATH = RAW_DIR / "manifest.json"
NASA_TAP_URL = "https://exoplanetarchive.ipac.caltech.edu/TAP/sync"
NASA_PSCOMPPARS_QUERY = """
SELECT pl_name, hostname, sy_snum, sy_pnum, discoverymethod, disc_year, disc_facility,
    pl_orbper, pl_orbsmax, pl_rade, pl_bmasse, pl_orbeccen, pl_insol, pl_eqt, st_spectype,
    st_teff, st_rad, st_mass, sy_dist, sy_vmag, sy_gaiamag
FROM pscomppars
"""
NASA_PS_DATES_QUERY = """
SELECT pl_name, pl_pubdate, releasedate
FROM ps
WHERE default_flag = 1
"""

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()

def fetch_tap_query(query: str, dest: Path, label: str, force: bool = False) -> bool:
    if dest.exists() and not force:
        print(f"[SKIP] {dest} already exists (use --force to refresh).")
        return False
    print(f"[FETCH] Querying NASA TAP ({label})...")
    response = requests.get(NASA_TAP_URL, params={"query": " ".join(query.split()), "format": "csv"}, timeout=120, stream=True,)
    response.raise_for_status()
    tmp_path = dest.with_suffix(".csv.tmp")
    with tmp_path.open("wb") as f:
        for chunk in response.iter_content(chunk_size=65536):
            if chunk:
                f.write(chunk)
    tmp_path.replace(dest)
    print(f"[OK] Saved {label} to {dest} ({dest.stat().st_size:,} bytes).")
    return True

def write_manifest(files: dict[str, Path]) -> None:
    """Record ingestion metadata and checksums for lineage tracking."""
    manifest = {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "sources": {
            name: {"path": str(path), "size_bytes": path.stat().st_size, "sha256": sha256_file(path),} for name, path in files.items() if path.exists()
        },
    }
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch live NASA Exoplanet Archive TAP tables.")
    parser.add_argument("--force", action="store_true", help="Re-download files even if they exist.")
    args = parser.parse_args()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    comp_path = RAW_DIR / "nasa_pscomppars.csv"
    dates_path = RAW_DIR / "nasa_ps_dates.csv"
    updated = False
    updated |= fetch_tap_query(NASA_PSCOMPPARS_QUERY, comp_path, "pscomppars", force=args.force)
    updated |= fetch_tap_query(NASA_PS_DATES_QUERY, dates_path, "ps (dates)", force=args.force)
    if updated or not MANIFEST_PATH.exists():
        write_manifest({"nasa_pscomppars": comp_path, "nasa_ps_dates": dates_path})
        print(f"[OK] Updated lineage manifest at {MANIFEST_PATH}.")

if __name__ == "__main__":
    main()