#!/usr/bin/env python3
"""Full warehouse builder for twcompany-actions-probe.

Streams OpenFun g0v twcompany S3 snapshots (companies + businesses) and
Ministry of Finance BGMOPEN1.zip, merges them per leading digit (0..9)
to keep RAM < 500 MB and disk usage compact, and writes 1,000 gzipped
prefix shards at data/by_prefix/<000..999>.json.gz plus data/manifest.json.
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import os
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from twcompany_lib import (  # noqa: E402
    MOF_BGMOPEN1_URL,
    S3_BASE_URL,
    iter_mof_zip_rows,
    merge_records,
    parse_s3_line,
    write_prefix_shard,
)


def download_file(url: str, dest: Path, force: bool = False) -> Optional[str]:
    """Download a remote URL atomically via curl with retries, returning Last-Modified header if available."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return None
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    cmd = [
        "curl",
        "-fsSL",
        "--retry",
        "4",
        "--retry-delay",
        "3",
        "--max-time",
        "300",
        "-o",
        str(tmp),
        url,
    ]
    subprocess.run(cmd, check=True)
    os.replace(tmp, dest)
    return fetch_last_modified(url)


def fetch_last_modified(url: str) -> Optional[str]:
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "twcompany-actions-probe/1.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.headers.get("Last-Modified")
    except Exception:
        return None


def bucket_mof_zip(zip_path: Path, buckets_dir: Path) -> Dict[str, int]:
    """Stream BGMOPEN1.zip into 10 temporary JSONL files by leading tax-ID digit."""
    if buckets_dir.exists():
        shutil.rmtree(buckets_dir)
    buckets_dir.mkdir(parents=True, exist_ok=True)

    handles = {str(d): (buckets_dir / f"{d}.jsonl").open("w", encoding="utf-8") for d in range(10)}
    counts = {"total": 0}
    try:
        for tax_id, rec in iter_mof_zip_rows(zip_path):
            handles[tax_id[0]].write(f"{tax_id}\t{json.dumps(rec, ensure_ascii=False, separators=(',', ':'))}\n")
            counts["total"] += 1
    finally:
        for fh in handles.values():
            fh.close()
    return counts


def ingest_s3_gzip(gz_path: Path, kind_hint: str, prefix_map: Dict[str, Dict[str, Dict[str, Any]]], sync_date: str) -> int:
    if not gz_path.exists():
        return 0
    count = 0
    with gzip.open(gz_path, "rt", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\r\n")
            parsed = parse_s3_line(line, kind_hint=kind_hint)
            if not parsed:
                continue
            tax_id, rec = parsed
            prefix = tax_id[:3]
            bucket = prefix_map.get(prefix)
            if bucket is None:
                continue
            bucket[tax_id] = merge_records(bucket.get(tax_id), rec, sync_date=sync_date)
            count += 1
    return count


def build_warehouse(
    data_dir: Path,
    cache_dir: Path,
    *,
    refresh_mof: bool = False,
    refresh_s3: bool = False,
    cleanup_s3: bool = True,
    skip_s3: bool = False,
    digits: Optional[List[int]] = None,
) -> Dict[str, Any]:
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    mof_zip = cache_dir / "BGMOPEN1.zip"
    print(f"[build_full] Ensuring MOF BGMOPEN1.zip at {mof_zip}...")
    mof_last_modified = download_file(MOF_BGMOPEN1_URL, mof_zip, force=refresh_mof) or fetch_last_modified(MOF_BGMOPEN1_URL)

    buckets_dir = cache_dir / "mof_buckets"
    print("[build_full] Bucketing BGMOPEN1.zip by leading digit (0..9)...")
    mof_stats = bucket_mof_zip(mof_zip, buckets_dir)
    print(f"[build_full] MOF rows parsed: {mof_stats['total']:,}")

    s3_last_modified = None if skip_s3 else fetch_last_modified(f"{S3_BASE_URL}/00000000.json.gz")
    target_digits = digits if digits is not None else list(range(10))

    by_prefix_dir = data_dir / "by_prefix"
    by_prefix_dir.mkdir(parents=True, exist_ok=True)

    total_records = 0
    total_bytes = 0
    by_kind = {"company": 0, "business": 0, "tax_only": 0}
    active_count = 0
    shards_meta: Dict[str, Dict[str, int]] = {}

    for d in target_digits:
        prefix_map: Dict[str, Dict[str, Dict[str, Any]]] = {f"{d}{j:02d}": {} for j in range(100)}
        comp_loaded = 0
        buss_loaded = 0

        if not skip_s3:
            comp_gz = cache_dir / "s3" / f"{d}0000000.json.gz"
            buss_gz = cache_dir / "s3" / f"bussiness-{d}0000000.json.gz"
            print(f"[build_full] Digit {d}: syncing S3 companies & businesses...")
            download_file(f"{S3_BASE_URL}/{d}0000000.json.gz", comp_gz, force=refresh_s3)
            comp_loaded = ingest_s3_gzip(comp_gz, "company", prefix_map, today)
            if cleanup_s3 and comp_gz.exists():
                comp_gz.unlink()

            download_file(f"{S3_BASE_URL}/bussiness-{d}0000000.json.gz", buss_gz, force=refresh_s3)
            buss_loaded = ingest_s3_gzip(buss_gz, "business", prefix_map, today)
            if cleanup_s3 and buss_gz.exists():
                buss_gz.unlink()

        mof_file = buckets_dir / f"{d}.jsonl"
        mof_loaded = 0
        if mof_file.exists():
            with mof_file.open("r", encoding="utf-8") as fh:
                for raw in fh:
                    tax_id, json_part = raw.rstrip("\n").split("\t", 1)
                    rec = json.loads(json_part)
                    bucket = prefix_map[tax_id[:3]]
                    bucket[tax_id] = merge_records(bucket.get(tax_id), rec, sync_date=today)
                    mof_loaded += 1

        digit_records = 0
        for pfx, bucket in prefix_map.items():
            shard_path = by_prefix_dir / f"{pfx}.json.gz"
            size_bytes = write_prefix_shard(shard_path, pfx, bucket)
            total_bytes += size_bytes
            cnt = len(bucket)
            digit_records += cnt
            total_records += cnt
            shards_meta[pfx] = {"count": cnt, "bytes": size_bytes}
            for rec in bucket.values():
                k = rec.get("kind") or "tax_only"
                by_kind[k] = by_kind.get(k, 0) + 1
                status = rec.get("status") or ""
                if status == "核准設立" or (not status and "mof" in (rec.get("sources") or [])):
                    active_count += 1

        print(
            f"[build_full] Digit {d} complete: records={digit_records:,} "
            f"(s3_comp={comp_loaded:,}, s3_buss={buss_loaded:,}, mof={mof_loaded:,})"
        )

    if buckets_dir.exists():
        shutil.rmtree(buckets_dir)

    manifest: Dict[str, Any] = {
        "version": 1,
        "built_at": now_iso,
        "synced_at": now_iso,
        "total_records": total_records,
        "active_estimated": active_count,
        "by_kind": by_kind,
        "shard_count": len(shards_meta),
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
        "sources": {
            "openfun_s3_last_modified": s3_last_modified,
            "mof_bgmopen1_last_modified": mof_last_modified,
            "mof_rows": mof_stats["total"],
        },
        "shards": shards_meta,
    }
    manifest_path = data_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    recent_path = data_dir / "recent_changes.json.gz"
    if not recent_path.exists():
        tmp_recent = recent_path.with_suffix(".json.gz.tmp")
        with gzip.open(tmp_recent, "wb", compresslevel=6) as gz:
            gz.write(json.dumps({"updated_at": now_iso, "count": 0, "changes": []}, ensure_ascii=False).encode("utf-8"))
        os.replace(tmp_recent, recent_path)

    print(
        f"[build_full] Done! Total records={total_records:,}, shards={len(shards_meta)}, "
        f"total size={manifest['total_mb']} MB"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Build full 3-digit prefix sharded warehouse from S3 + MOF.")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--cache-dir", type=Path, default=Path(".cache"))
    parser.add_argument("--refresh-mof", action="store_true")
    parser.add_argument("--refresh-s3", action="store_true")
    parser.add_argument("--keep-s3", action="store_true", help="Keep downloaded S3 .json.gz files in .cache/s3")
    parser.add_argument("--skip-s3", action="store_true", help="Build strictly from MOF BGMOPEN1.zip")
    parser.add_argument("--digits", type=str, default="", help="Optional comma-separated subset of leading digits (e.g. 0,2)")
    args = parser.parse_args()

    digits = [int(x.strip()) for x in args.digits.split(",") if x.strip()] if args.digits else None
    build_warehouse(
        args.data_dir,
        args.cache_dir,
        refresh_mof=args.refresh_mof,
        refresh_s3=args.refresh_s3,
        cleanup_s3=not args.keep_s3,
        skip_s3=args.skip_s3,
        digits=digits,
    )


if __name__ == "__main__":
    main()
