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
NASA_ADQL_QUERY = """
    SELECT pl_name, hostname, default_flag, sy_snum, sy_pnum, 
    discoverymethod, disc_year, disc_facility, pl_pubdate, releasedate, pl_orbper, 
    pl_orbsmax, pl_rade, pl_bmasse, pl_orbeccen, pl_insol, pl_eqt, st_spectype, st_teff, st_rad, st_mass, sy_dist, sy_vmag
    FROM ps WHERE default_flag = 1
"""
KAGGLE_DATASET = "adityamishraml/nasaexoplanets"
KAGGLE_FILENAME = "cleaned_5250.csv"

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()

def fetch_nasa_tap(dest: Path, force: bool = False) -> bool:
    """Download canonical NASA Planetary Systems table atomically."""
    if dest.exists() and not force:
        print(f"[SKIP] {dest} already exists (use --force to refresh).")
        return False
    print("[FETCH] Querying NASA Exoplanet Archive TAP API...")
    response = requests.get(NASA_TAP_URL, params={"query": " ".join(NASA_ADQL_QUERY.split()), "format": "csv"}, timeout=120, stream=True,)
    response.raise_for_status()
    # Write to a temporary file first so interrupted downloads never leave corrupt CSVs
    tmp_path = dest.with_suffix(".csv.tmp")
    with tmp_path.open("wb") as f:
        for chunk in response.iter_content(chunk_size=65536):
            if chunk:
                f.write(chunk)
    tmp_path.replace(dest)
    print(f"[OK] Saved NASA TAP snapshot to {dest} ({dest.stat().st_size:,} bytes).")
    return True

def fetch_kaggle_dataset(dest: Path, force: bool = False) -> bool:
    """Download Kaggle dataset using default user cache and copy only the CSV."""
    if dest.exists() and not force:
        print(f"[SKIP] {dest} already exists (use --force to refresh).")
        return False
    print(f"[FETCH] Downloading Kaggle dataset '{KAGGLE_DATASET}'...")
    
    cached_dir = Path(kagglehub.dataset_download(KAGGLE_DATASET, force_download=force))
    src_csv = cached_dir / KAGGLE_FILENAME
    if not src_csv.exists():
        raise FileNotFoundError(f"Expected '{KAGGLE_FILENAME}' inside {cached_dir}")
    tmp_path = dest.with_suffix(".csv.tmp")
    shutil.copy2(src_csv, tmp_path)
    tmp_path.replace(dest)
    print(f"[OK] Copied {KAGGLE_FILENAME} to {dest} ({dest.stat().st_size:,} bytes).")
    return True

def write_manifest(files: dict[str, Path]) -> None:
    """Record ingestion metadata and checksums for lineage tracking."""
    manifest = {"fetched_at_utc": datetime.now(timezone.utc).isoformat(), "sources": {},}
    for name, path in files.items():
        if path.exists():
            manifest["sources"][name] = {"path": str(path), "size_bytes": path.stat().st_size, "sha256": sha256_file(path),}
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch raw exoplanet datasets into data/raw/.")
    parser.add_argument("--force", action="store_true", help="Re-download files even if they exist.")
    parser.add_argument("--source", choices=["all", "nasa", "kaggle"], default="all", help="Choose which upstream source to fetch.",)
    args = parser.parse_args()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    nasa_path = RAW_DIR / "nasa_ps_default.csv"
    kaggle_path = RAW_DIR / "cleaned_5250.csv"
    updated = False
    if args.source in ("all", "nasa"):
        updated |= fetch_nasa_tap(nasa_path, force=args.force)
    if args.source in ("all", "kaggle"):
        updated |= fetch_kaggle_dataset(kaggle_path, force=args.force)
    if updated or not MANIFEST_PATH.exists():
        write_manifest({"nasa_tap_ps": nasa_path, "kaggle_cleaned": kaggle_path})
        print(f"[OK] Updated lineage manifest at {MANIFEST_PATH}.")

if __name__ == "__main__":
    main()