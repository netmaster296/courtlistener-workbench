# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 netmaster296
"""Discover and pin CourtListener bulk-data snapshots from Free Law Project's S3 bucket.

Queries the public AWS S3 ListObjectsV2 endpoint at:
    https://com-courtlistener-storage.s3.amazonaws.com/?list-type=2&prefix=bulk-data/

Writes pinned snapshot manifests to:
    warehouse/manifest/s3_snapshot.json
    warehouse/manifest/s3_snapshot.tsv
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.schema_defs import PROFILES, S3_BUCKET_URL, S3_BULK_PREFIX, get_root
except ImportError:
    from schema_defs import PROFILES, S3_BUCKET_URL, S3_BULK_PREFIX, get_root

S3_XML_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
FILENAME_RE = re.compile(r"^([a-z0-9_-]+)-(\d{4}-\d{2}-\d{2})\.([a-z0-9.]+)$")


@dataclass(frozen=True)
class S3ObjectRecord:
    """One parsed object entry from an S3 ListObjectsV2 XML response."""

    key: str
    table: str | None
    snapshot_date: str | None
    extension: str | None
    size_bytes: int
    last_modified: str
    etag: str
    url: str
    profiles: tuple[str, ...]


def profiles_for_table(table: str | None) -> tuple[str, ...]:
    """Return all download profiles that include the given table slug."""
    if not table:
        return ()
    return tuple(name for name, members in PROFILES.items() if table in members)


def parse_bulk_key(key: str, prefix: str = S3_BULK_PREFIX) -> tuple[str | None, str | None, str | None]:
    """Extract (table_slug, snapshot_date, extension) from a top-level bulk-data S3 key.

    Nested subdirectories (e.g. `bulk-data/eyecite/...` or `bulk-data/randoms/...`)
    return `(None, None, None)` so they are excluded from snapshot pinning.
    """
    if not key.startswith(prefix):
        return (None, None, None)
    rel = key[len(prefix) :]
    if "/" in rel:
        return (None, None, None)
    match = FILENAME_RE.match(rel)
    if not match:
        return (None, None, None)
    return (match.group(1), match.group(2), match.group(3))


def parse_s3_list_xml(
    xml_bytes: bytes,
    bucket_url: str = S3_BUCKET_URL,
    prefix: str = S3_BULK_PREFIX,
) -> tuple[list[S3ObjectRecord], str | None]:
    """Parse one S3 ListObjectsV2 XML page into object records and next continuation token."""
    root = ET.fromstring(xml_bytes)
    records: list[S3ObjectRecord] = []
    base = bucket_url.rstrip("/")

    for elem in root.findall("s3:Contents", S3_XML_NS):
        key_el = elem.find("s3:Key", S3_XML_NS)
        size_el = elem.find("s3:Size", S3_XML_NS)
        lm_el = elem.find("s3:LastModified", S3_XML_NS)
        etag_el = elem.find("s3:ETag", S3_XML_NS)
        if key_el is None or not key_el.text:
            continue
        key = key_el.text
        table, snap_date, ext = parse_bulk_key(key, prefix=prefix)
        size_bytes = int(size_el.text) if (size_el is not None and size_el.text) else 0
        last_modified = lm_el.text if (lm_el is not None and lm_el.text) else ""
        etag = etag_el.text.strip('"') if (etag_el is not None and etag_el.text) else ""
        records.append(
            S3ObjectRecord(
                key=key,
                table=table,
                snapshot_date=snap_date,
                extension=ext,
                size_bytes=size_bytes,
                last_modified=last_modified,
                etag=etag,
                url=f"{base}/{urllib.parse.quote(key, safe='/')}",
                profiles=profiles_for_table(table),
            )
        )

    is_trunc = root.find("s3:IsTruncated", S3_XML_NS)
    next_tok = None
    if is_trunc is not None and (is_trunc.text or "").lower() == "true":
        tok_el = root.find("s3:NextContinuationToken", S3_XML_NS)
        if tok_el is not None and tok_el.text:
            next_tok = tok_el.text
    return records, next_tok


def fetch_all_s3_objects(
    bucket_url: str = S3_BUCKET_URL,
    prefix: str = S3_BULK_PREFIX,
    timeout: int = 30,
) -> list[S3ObjectRecord]:
    """Paginate through all objects under `prefix` in the public S3 bucket."""
    all_records: list[S3ObjectRecord] = []
    token: str | None = None
    base = bucket_url.rstrip("/")

    while True:
        params = {"list-type": "2", "prefix": prefix}
        if token:
            params["continuation-token"] = token
        url = f"{base}/?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(url, headers={"User-Agent": "courtlistener-workbench/0.1"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            xml_bytes = resp.read()
        page_records, token = parse_s3_list_xml(xml_bytes, bucket_url=bucket_url, prefix=prefix)
        all_records.extend(page_records)
        if not token:
            break
    return all_records


def select_snapshot(
    records: list[S3ObjectRecord],
    snapshot_date: str | None = None,
) -> tuple[str, list[S3ObjectRecord]]:
    """Select either the latest snapshot date or a specific pinned snapshot date.

    When `snapshot_date` is None, picks the latest available date for each
    `(table, extension)` pair and records the maximum date across selected tables.
    """
    dated = [r for r in records if r.table is not None and r.snapshot_date is not None]
    if not dated:
        raise ValueError("No dated CourtListener bulk-data objects found in S3 listing.")

    if snapshot_date:
        selected = sorted(
            [r for r in dated if r.snapshot_date == snapshot_date],
            key=lambda r: (r.table or "", r.extension or ""),
        )
        if not selected:
            available = sorted({r.snapshot_date for r in dated if r.snapshot_date})
            raise ValueError(
                f"Snapshot date {snapshot_date!r} not found. Available dates include: {available[-5:]}"
            )
        return snapshot_date, selected

    by_table: dict[tuple[str, str], list[S3ObjectRecord]] = defaultdict(list)
    for rec in dated:
        by_table[(rec.table or "", rec.extension or "")].append(rec)

    selected = []
    for _key, items in sorted(by_table.items()):
        items.sort(key=lambda r: r.snapshot_date or "")
        selected.append(items[-1])

    latest_date = max(r.snapshot_date for r in selected if r.snapshot_date)
    return latest_date, selected


def write_snapshot_manifests(
    out_dir: Path,
    snapshot_date: str,
    selected: list[S3ObjectRecord],
    total_bucket_objects: int,
    bucket_url: str = S3_BUCKET_URL,
    prefix: str = S3_BULK_PREFIX,
) -> tuple[Path, Path]:
    """Write pinned S3 snapshot metadata to JSON and TSV manifests."""
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "s3_snapshot.json"
    tsv_path = out_dir / "s3_snapshot.tsv"

    profile_totals: dict[str, int] = {}
    for pname in PROFILES:
        profile_totals[pname] = sum(r.size_bytes for r in selected if pname in r.profiles)

    payload = {
        "discovered_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "bucket_url": bucket_url,
        "prefix": prefix,
        "snapshot_date": snapshot_date,
        "total_bucket_objects": total_bucket_objects,
        "selected_object_count": len(selected),
        "total_selected_bytes": sum(r.size_bytes for r in selected),
        "profile_bytes": profile_totals,
        "objects": [asdict(r) for r in selected],
    }
    json_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8", newline="\n")

    fieldnames = [
        "table",
        "snapshot_date",
        "extension",
        "size_bytes",
        "etag",
        "last_modified",
        "key",
        "url",
        "profiles",
    ]
    with open(tsv_path, "w", encoding="utf-8", newline="\n") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        for rec in selected:
            writer.writerow(
                {
                    "table": rec.table or "",
                    "snapshot_date": rec.snapshot_date or "",
                    "extension": rec.extension or "",
                    "size_bytes": rec.size_bytes,
                    "etag": rec.etag,
                    "last_modified": rec.last_modified,
                    "key": rec.key,
                    "url": rec.url,
                    "profiles": ",".join(rec.profiles),
                }
            )
    return json_path, tsv_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None, help="Warehouse root (default: CLW_ROOT or repo root)")
    parser.add_argument("--snapshot", default=None, help="Pin a specific YYYY-MM-DD snapshot date (default: latest)")
    parser.add_argument("--bucket-url", default=S3_BUCKET_URL, help="S3 bucket base URL")
    parser.add_argument("--prefix", default=S3_BULK_PREFIX, help="S3 key prefix")
    parser.add_argument("--timeout", type=int, default=30, help="HTTP timeout in seconds")
    args = parser.parse_args(argv)

    root = get_root(args.root)
    records = fetch_all_s3_objects(bucket_url=args.bucket_url, prefix=args.prefix, timeout=args.timeout)
    snap_date, selected = select_snapshot(records, snapshot_date=args.snapshot)
    json_path, tsv_path = write_snapshot_manifests(
        out_dir=root / "warehouse" / "manifest",
        snapshot_date=snap_date,
        selected=selected,
        total_bucket_objects=len(records),
        bucket_url=args.bucket_url,
        prefix=args.prefix,
    )
    total_gb = sum(r.size_bytes for r in selected) / (1024**3)
    print(
        f"Discovered {len(records)} S3 objects; pinned snapshot {snap_date} "
        f"({len(selected)} files, {total_gb:.2f} GiB total)."
    )
    print(f"Wrote {json_path}")
    print(f"Wrote {tsv_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
