# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Generate warehouse/manifest/files.tsv, SHA256SUMS.txt, and DuckDB warehouse/views.sql.

Walks `warehouse/` (core, quarantine, graph, qc, manifest) and optionally `raw/`,
computes SHA-256 digests and Parquet row counts via PyArrow metadata (no full scan),
and emits DuckDB views supporting BOTH local Parquet paths and zero-download remote
HTTPS `httpfs` querying (e.g., Source Cooperative or Zenodo URLs).
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import pyarrow.parquet as pq

try:
    from scripts.schema_defs import get_root, sha256_file
except ImportError:
    from schema_defs import get_root, sha256_file

EXCLUDED_DIRS = {"tmp", "__pycache__"}
SELF_GENERATED = {
    "warehouse/manifest/files.tsv",
    "warehouse/manifest/SHA256SUMS.txt",
    "warehouse/views.sql",
}


def parquet_row_count(path: Path) -> int | None:
    """Read total row count from Parquet footer metadata without reading data pages."""
    if path.suffix.lower() != ".parquet":
        return None
    return int(pq.ParquetFile(path).metadata.num_rows)


def classify_file(relpath: str) -> tuple[str, str]:
    """Return (category, human_note) for a warehouse/raw file relative to ROOT."""
    if relpath.startswith("raw/"):
        return ("raw", "CourtListener bulk-data source download")
    if relpath.startswith("warehouse/core/"):
        return ("core", "FK-reconciled core Parquet table")
    if relpath.startswith("warehouse/quarantine/"):
        return ("quarantine", "Referential-integrity orphan quarantine Parquet table")
    if relpath.startswith("warehouse/graph/"):
        return ("graph", "Derived directed citation graph / PageRank Parquet table")
    if relpath.startswith("warehouse/qc/"):
        return ("qc", "Quality-control audit record")
    if relpath.startswith("warehouse/manifest/"):
        return ("manifest", "Snapshot or checksum manifest")
    return ("other", "Warehouse artifact")


def collect_manifest_entries(root: Path, include_raw: bool = True) -> list[dict]:
    """Scan warehouse/ (and optionally raw/) to build sorted manifest entries."""
    candidates: list[Path] = []
    scan_dirs = [root / "warehouse"]
    if include_raw and (root / "raw").is_dir():
        scan_dirs.insert(0, root / "raw")

    for base in scan_dirs:
        if not base.is_dir():
            continue
        for p in sorted(base.rglob("*")):
            if not p.is_file():
                continue
            rel_parts = p.relative_to(root).parts
            if any(part in EXCLUDED_DIRS for part in rel_parts):
                continue
            if "reports" in rel_parts:
                continue
            relpath = p.relative_to(root).as_posix()
            if relpath in SELF_GENERATED:
                continue
            candidates.append(p)

    entries: list[dict] = []
    for p in sorted(candidates, key=lambda x: x.relative_to(root).as_posix()):
        relpath = p.relative_to(root).as_posix()
        category, note = classify_file(relpath)
        rows = parquet_row_count(p)
        entries.append(
            {
                "relpath": relpath,
                "category": category,
                "size_bytes": p.stat().st_size,
                "row_count": "" if rows is None else rows,
                "sha256": sha256_file(p),
                "note": note,
            }
        )
    return entries


def discover_warehouse_views(warehouse_dir: Path) -> list[tuple[str, bool, list[str]]]:
    """Discover all materialized Parquet tables under core/, quarantine/, and graph/.

    Returns list of `(view_name, is_hive_partitioned, relative_paths_under_warehouse)`.
    """
    specs: list[tuple[str, bool, list[str]]] = []

    def _scan_layer(layer: str, prefix: str = "") -> None:
        layer_dir = warehouse_dir / layer
        if not layer_dir.is_dir():
            return
        # Single parquet files directly under layer/
        seen_names: set[str] = set()
        for child in sorted(layer_dir.iterdir(), key=lambda p: p.name):
            if child.is_file() and child.suffix.lower() == ".parquet":
                vname = f"{prefix}{child.stem}"
                if vname in seen_names:
                    continue
                seen_names.add(vname)
                specs.append((vname, False, [child.relative_to(warehouse_dir).as_posix()]))
            elif child.is_dir():
                parts = sorted(p.relative_to(warehouse_dir).as_posix() for p in child.rglob("*.parquet"))
                if parts:
                    vname = f"{prefix}{child.name}"
                    if vname in seen_names:
                        continue
                    seen_names.add(vname)
                    specs.append((vname, True, parts))

    _scan_layer("core", prefix="")
    _scan_layer("quarantine", prefix="quarantine_")
    _scan_layer("graph", prefix="")
    return specs


def render_views_sql(
    warehouse_dir: Path,
    remote_base_url: str | None = None,
) -> str:
    """Render DuckDB `CREATE OR REPLACE VIEW` SQL for local or HTTPS `httpfs` querying.

    - Local mode (`remote_base_url=None`): uses POSIX paths under `warehouse_dir`
      (and glob `**/*.parquet` with `hive_partitioning=true` for partitioned tables).
    - Remote mode (`remote_base_url="https://data.source.coop/..."`): prepends
      `INSTALL httpfs; LOAD httpfs;` and enumerates every Parquet URL explicitly so
      plain HTTPS servers (which lack directory listing/globbing) work out of the box.
    """
    specs = discover_warehouse_views(warehouse_dir)
    lines: list[str] = [
        "-- SPDX-License-Identifier: GPL-3.0-or-later",
        "-- Generated by scripts/build_manifest.py",
    ]
    if remote_base_url:
        base = remote_base_url.rstrip("/")
        lines.extend(
            [
                f"-- Mode: remote HTTPS httpfs ({base})",
                "INSTALL httpfs;",
                "LOAD httpfs;",
                "",
            ]
        )
    else:
        base = warehouse_dir.resolve().as_posix().rstrip("/")
        lines.extend(
            [
                f"-- Mode: local Parquet warehouse ({base})",
                "-- Override at runtime via scripts/run_report_sql.py or CLW_ROOT.",
                "",
            ]
        )

    for view_name, is_hive, rel_files in specs:
        if remote_base_url:
            urls = [f"'{base}/{rf}'" for rf in rel_files]
            if len(urls) == 1 and not is_hive:
                expr = f"read_parquet({urls[0]})"
            else:
                opts = ", hive_partitioning=true, union_by_name=true" if is_hive else ", union_by_name=true"
                expr = f"read_parquet([{', '.join(urls)}]{opts})"
        else:
            if is_hive:
                # Partition parent dir is first two segments: e.g. core/dockets
                parts = rel_files[0].split("/")
                parent_rel = "/".join(parts[:2])
                glob_path = f"{base}/{parent_rel}/**/*.parquet".replace("'", "''")
                expr = f"read_parquet('{glob_path}', hive_partitioning=true, union_by_name=true)"
            else:
                local_path = f"{base}/{rel_files[0]}".replace("'", "''")
                expr = f"read_parquet('{local_path}')"
        lines.append(f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM {expr};")

    lines.append("")
    return "\n".join(lines)


def build_manifest(
    root: Path,
    include_raw: bool = True,
    remote_base_url: str | None = None,
) -> tuple[Path, Path, Path, list[dict]]:
    """Build files.tsv, SHA256SUMS.txt, and warehouse/views.sql."""
    warehouse_dir = root / "warehouse"
    manifest_dir = warehouse_dir / "manifest"
    manifest_dir.mkdir(parents=True, exist_ok=True)

    entries = collect_manifest_entries(root, include_raw=include_raw)
    files_tsv = manifest_dir / "files.tsv"
    fieldnames = ["relpath", "category", "size_bytes", "row_count", "sha256", "note"]
    with open(files_tsv, "w", encoding="utf-8", newline="\n") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        for entry in entries:
            writer.writerow(entry)

    sums_path = manifest_dir / "SHA256SUMS.txt"
    sum_lines = [f"{entry['sha256']}  {entry['relpath']}" for entry in entries]
    sums_path.write_text("\n".join(sum_lines) + ("\n" if sum_lines else ""), encoding="utf-8", newline="\n")

    views_path = warehouse_dir / "views.sql"
    views_sql = render_views_sql(warehouse_dir, remote_base_url=remote_base_url)
    views_path.write_text(views_sql, encoding="utf-8", newline="\n")

    return files_tsv, sums_path, views_path, entries


def verify_sha256sums(root: Path, sums_path: Path | None = None) -> tuple[int, list[str]]:
    """Verify every digest listed in SHA256SUMS.txt against files under `root`."""
    target = sums_path or (root / "warehouse" / "manifest" / "SHA256SUMS.txt")
    if not target.is_file():
        raise FileNotFoundError(f"Checksum file not found: {target}")
    checked = 0
    errors: list[str] = []
    for raw_line in target.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        expected, relpath = line.split(None, 1)
        relpath = relpath.lstrip("*")
        fpath = root / relpath
        if not fpath.is_file():
            errors.append(f"MISSING: {relpath}")
            continue
        actual = sha256_file(fpath)
        if actual.lower() != expected.lower():
            errors.append(f"MISMATCH: {relpath} (expected {expected}, got {actual})")
        checked += 1
    return checked, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root (default: CLW_ROOT or repo root)")
    parser.add_argument("--no-raw", action="store_true", help="Exclude raw/ files from files.tsv and SHA256SUMS.txt")
    parser.add_argument(
        "--remote-base-url",
        default=None,
        help="Emit views.sql for zero-download HTTPS httpfs queries against this base URL (e.g. Source Cooperative)",
    )
    parser.add_argument("--verify", action="store_true", help="Verify existing SHA256SUMS.txt instead of regenerating")
    args = parser.parse_args(argv)

    root = get_root(args.root)
    if args.verify:
        checked, errors = verify_sha256sums(root)
        if errors:
            for err in errors:
                print(err)
            return 1
        print(f"Verified {checked} file(s) in SHA256SUMS.txt: ALL OK.")
        return 0

    files_tsv, sums_path, views_path, entries = build_manifest(
        root=root,
        include_raw=not args.no_raw,
        remote_base_url=args.remote_base_url,
    )
    print(f"Manifested {len(entries)} file(s).")
    print(f"  {files_tsv}")
    print(f"  {sums_path}")
    print(f"  {views_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
