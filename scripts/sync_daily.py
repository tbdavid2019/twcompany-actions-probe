#!/usr/bin/env python3
"""Daily incremental sync for twcompany-actions-probe.

Downloads MOF daily tax registry (BGMOPEN1.zip), diffs every 3-digit prefix shard
to find newly created or modified tax IDs, optionally enriches new/changed companies
from MOEA GCIS Open Data API (up to --gcis-limit), writes only modified shards,
and records recent changes in data/recent_changes.json.gz + data/manifest.json.
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from twcompany_lib import (  # noqa: E402
    MOF_BGMOPEN1_URL,
    fetch_gcis_company,
    iter_mof_zip_rows,
    merge_records,
    read_prefix_shard,
    write_prefix_shard,
)

MAX_RECENT_CHANGES = 5000


def fetch_mof_zip(dest: Path, force: bool = True) -> Optional[str]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    last_mod = None
    try:
        req = urllib.request.Request(MOF_BGMOPEN1_URL, method="HEAD", headers={"User-Agent": "twcompany-actions-probe/1.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            last_mod = resp.headers.get("Last-Modified")
    except Exception:
        pass

    if dest.exists() and dest.stat().st_size > 0 and not force:
        return last_mod

    tmp = dest.with_suffix(".zip.tmp")
    subprocess.run(
        ["curl", "-fsSL", "--retry", "4", "--retry-delay", "3", "--max-time", "300", "-o", str(tmp), MOF_BGMOPEN1_URL],
        check=True,
    )
    os.replace(tmp, dest)
    return last_mod


def mof_changed(existing: Optional[Dict[str, Any]], mof_rec: Dict[str, Any]) -> bool:
    """Detect whether MOF fields differ meaningfully from stored shard record."""
    if not existing:
        return True
    if existing.get("name") != mof_rec.get("name"):
        return True
    if (existing.get("org_type") or "") != (mof_rec.get("org_type") or ""):
        return True
    if (existing.get("use_invoice") is not None or mof_rec.get("use_invoice") is not None) and existing.get("use_invoice") != mof_rec.get("use_invoice"):
        return True
    if (existing.get("tax_industries") or []) != (mof_rec.get("tax_industries") or []):
        return True
    if (existing.get("head_id") or "") != (mof_rec.get("head_id") or ""):
        return True
    if "mof" not in (existing.get("sources") or []):
        return True
    if not existing.get("capital") and mof_rec.get("capital"):
        return True
    return False


def is_company_org(mof_rec: Dict[str, Any], existing: Optional[Dict[str, Any]]) -> bool:
    org = mof_rec.get("org_type") or ""
    if "公司" in org:
        return True
    if existing and existing.get("kind") == "company":
        return True
    return False


def run_daily_sync(
    data_dir: Path,
    cache_dir: Path,
    *,
    gcis_limit: int = 400,
    gcis_delay: float = 0.08,
    refresh_mof: bool = True,
    gcis_fetcher=fetch_gcis_company,
) -> Dict[str, Any]:
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    manifest_path = data_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing {manifest_path}. Run build_full.py first.")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    mof_zip = cache_dir / "BGMOPEN1.zip"
    print(f"[sync_daily] Checking MOF daily file ({mof_zip})...")
    mof_last_mod = fetch_mof_zip(mof_zip, force=refresh_mof)

    mof_by_prefix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    mof_total = 0
    for tax_id, rec in iter_mof_zip_rows(mof_zip):
        mof_by_prefix.setdefault(tax_id[:3], {})[tax_id] = rec
        mof_total += 1
    print(f"[sync_daily] Loaded {mof_total:,} MOF rows across {len(mof_by_prefix)} prefixes.")

    by_prefix_dir = data_dir / "by_prefix"
    shards_meta: Dict[str, Dict[str, int]] = dict(manifest.get("shards") or {})

    new_candidates: List[Tuple[str, Dict[str, Any]]] = []
    updated_candidates: List[Tuple[str, Dict[str, Any]]] = []
    touched_prefixes: set[str] = set()
    recent_events: List[Dict[str, Any]] = []

    shard_cache: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for pfx, incoming_map in sorted(mof_by_prefix.items()):
        shard_path = by_prefix_dir / f"{pfx}.json.gz"
        existing_map = read_prefix_shard(shard_path)
        prefix_dirty = False
        for tax_id, mof_rec in incoming_map.items():
            prev = existing_map.get(tax_id)
            if not mof_changed(prev, mof_rec):
                continue
            prefix_dirty = True
            change_type = "new" if prev is None else "updated"
            existing_map[tax_id] = merge_records(prev, mof_rec, sync_date=today)
            recent_events.append(
                {
                    "id": tax_id,
                    "name": mof_rec.get("name"),
                    "org_type": mof_rec.get("org_type") or "",
                    "change_type": change_type,
                    "date": today,
                    "prefix": pfx,
                }
            )
            if is_company_org(mof_rec, prev):
                if prev is None:
                    new_candidates.append((tax_id, mof_rec))
                else:
                    updated_candidates.append((tax_id, mof_rec))

        if prefix_dirty:
            shard_cache[pfx] = existing_map
            touched_prefixes.add(pfx)

    gcis_targets = (new_candidates + updated_candidates)[: max(0, gcis_limit)]
    gcis_enriched = 0
    for idx, (tax_id, _) in enumerate(gcis_targets):
        pfx = tax_id[:3]
        if pfx not in shard_cache:
            shard_cache[pfx] = read_prefix_shard(by_prefix_dir / f"{pfx}.json.gz")
        try:
            gcis_rec = gcis_fetcher(tax_id)
        except Exception as exc:
            print(f"[sync_daily] GCIS lookup warning for {tax_id}: {exc}")
            gcis_rec = None
        if gcis_rec:
            shard_cache[pfx][tax_id] = merge_records(shard_cache[pfx].get(tax_id), gcis_rec, sync_date=today)
            touched_prefixes.add(pfx)
            gcis_enriched += 1
        if gcis_delay > 0 and idx + 1 < len(gcis_targets):
            time.sleep(gcis_delay)

    for pfx in sorted(touched_prefixes):
        bucket = shard_cache[pfx]
        size_bytes = write_prefix_shard(by_prefix_dir / f"{pfx}.json.gz", pfx, bucket)
        shards_meta[pfx] = {"count": len(bucket), "bytes": size_bytes}

    total_records = sum(v.get("count", 0) for v in shards_meta.values())
    total_bytes = sum(v.get("bytes", 0) for v in shards_meta.values())

    recent_path = data_dir / "recent_changes.json.gz"
    prior_changes: List[Dict[str, Any]] = []
    if recent_path.exists():
        try:
            with gzip.open(recent_path, "rb") as gz:
                prior_changes = json.loads(gz.read().decode("utf-8")).get("changes") or []
        except Exception:
            prior_changes = []

    combined_changes = (recent_events + prior_changes)[:MAX_RECENT_CHANGES]
    tmp_recent = recent_path.with_suffix(".json.gz.tmp")
    with gzip.open(tmp_recent, "wb", compresslevel=6) as gz:
        gz.write(
            json.dumps(
                {"updated_at": now_iso, "count": len(combined_changes), "changes": combined_changes},
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        )
    os.replace(tmp_recent, recent_path)

    manifest["synced_at"] = now_iso
    manifest["total_records"] = total_records
    manifest["shard_count"] = len(shards_meta)
    manifest["total_bytes"] = total_bytes
    manifest["total_mb"] = round(total_bytes / (1024 * 1024), 2)
    manifest.setdefault("sources", {})
    if mof_last_mod:
        manifest["sources"]["mof_bgmopen1_last_modified"] = mof_last_mod
    manifest["sources"]["mof_rows"] = mof_total
    manifest["last_daily_sync"] = {
        "date": today,
        "new_mof_count": sum(1 for e in recent_events if e["change_type"] == "new"),
        "updated_mof_count": sum(1 for e in recent_events if e["change_type"] == "updated"),
        "total_events": len(recent_events),
        "gcis_enriched": gcis_enriched,
        "touched_shards": len(touched_prefixes),
    }
    manifest["shards"] = shards_meta
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(
        f"[sync_daily] Done! events={len(recent_events):,} "
        f"(gcis_enriched={gcis_enriched}), touched_shards={len(touched_prefixes)}, "
        f"total_records={total_records:,}"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily incremental sync against MOF BGMOPEN1.zip + MOEA GCIS API.")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--cache-dir", type=Path, default=Path(".cache"))
    parser.add_argument("--gcis-limit", type=int, default=400)
    parser.add_argument("--gcis-delay", type=float, default=0.08)
    parser.add_argument("--no-refresh-mof", action="store_true")
    args = parser.parse_args()

    run_daily_sync(
        args.data_dir,
        args.cache_dir,
        gcis_limit=args.gcis_limit,
        gcis_delay=args.gcis_delay,
        refresh_mof=not args.no_refresh_mof,
    )


if __name__ == "__main__":
    main()
