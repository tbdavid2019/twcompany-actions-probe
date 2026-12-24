"""Core utilities for Open Taiwan Company & Tax Registry warehouse (twcompany-actions-probe).

Data sources & attributions:
- OpenFun g0v twcompany S3 snapshots & parser conventions (BSD): https://github.com/openfunltd/twcompany
- Ministry of Finance (財政部) daily tax registry (BGMOPEN1.zip): https://eip.fia.gov.tw/data/BGMOPEN1.zip
- MOEA GCIS Open Data API (經濟部商工登記開放資料): https://data.gcis.nat.gov.tw/
"""

from __future__ import annotations

import csv
import datetime as dt
import gzip
import io
import json
import os
import re
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

S3_BASE_URL = "http://ronnywang-twcompany.s3-website-ap-northeast-1.amazonaws.com/files"
S3_PREFIX_DIGITS = [f"{i}0000000" for i in range(10)]
MOF_BGMOPEN1_URL = "https://eip.fia.gov.tw/data/BGMOPEN1.zip"
GCIS_API_BASE = "https://data.gcis.nat.gov.tw/od/data/api"

GCIS_ENDPOINTS = {
    "company_basic": "5F64D864-61CB-4D0D-8AD9-492047CC1EA6",
    "company_items": "236EE382-4942-41A9-BD03-CA0709025E7C",
    "company_directors": "4E5F7653-1B91-4DDC-99D5-468530FAE396",
    "company_branches": "FDB8D2C8-573D-4276-BFA4-8D3925ABE1CB",
    "business_basic": "7E6AFA72-AD6A-46D3-8681-ED77951D912D",
}

FULLWIDTH_TRANS = str.maketrans(
    "０１２３４５６７８９ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ　",
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz ",
)


def normalize_tax_id(raw_id: Any, fallback_id: Any = None) -> Optional[str]:
    """Normalize a tax ID (統編) to an 8-digit zero-padded string, or return None."""
    for candidate in (raw_id, fallback_id):
        if candidate is None:
            continue
        digits = re.sub(r"\D", "", str(candidate))
        if digits and len(digits) <= 8:
            return digits.zfill(8)
    return None


def normalize_text(value: Any) -> str:
    """Trim whitespace and normalize full-width spaces/ASCII digits where helpful."""
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value).replace("\u3000", " ")).strip()


def normalize_int(raw_value: Any) -> Optional[int]:
    """Convert raw money/share counts to int, returning None if empty/non-numeric."""
    if raw_value is None or raw_value == "":
        return None
    if isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, (int, float)):
        val = int(raw_value)
        return val if val >= 0 else None
    digits = re.sub(r"[^\d]", "", str(raw_value))
    return int(digits) if digits else None


def parse_tw_date(raw_date: Any) -> Optional[str]:
    """Convert S3 date dicts ({year, month, day}), ROC YYYMMDD (e.g. '1030415'), or ISO strings to YYYY-MM-DD."""
    if raw_date is None or raw_date == "":
        return None
    if isinstance(raw_date, dict):
        y = raw_date.get("year")
        m = raw_date.get("month")
        d = raw_date.get("day")
        if y and m and d:
            try:
                year = int(y)
                if year < 1900:
                    year += 1911
                return f"{year:04d}-{int(m):02d}-{int(d):02d}"
            except (TypeError, ValueError):
                return None
        return None

    s = re.sub(r"[^\d]", "", str(raw_date))
    if len(s) == 7:  # ROC YYYMMDD e.g. 1030415 -> 2014-04-15
        try:
            year = int(s[:3]) + 1911
            month = int(s[3:5])
            day = int(s[5:7])
            if 1 <= month <= 12 and 1 <= day <= 31:
                return f"{year:04d}-{month:02d}-{day:02d}"
        except ValueError:
            return None
    elif len(s) == 6:  # ROC YYMMDD e.g. 980101 -> 2009-01-01
        try:
            year = int(s[:2]) + 1911
            month = int(s[2:4])
            day = int(s[4:6])
            if 1 <= month <= 12 and 1 <= day <= 31:
                return f"{year:04d}-{month:02d}-{day:02d}"
        except ValueError:
            return None
    elif len(s) == 8:  # AD YYYYMMDD
        try:
            year = int(s[:4])
            month = int(s[4:6])
            day = int(s[6:8])
            if 1900 <= year <= 2100 and 1 <= month <= 12 and 1 <= day <= 31:
                return f"{year:04d}-{month:02d}-{day:02d}"
        except ValueError:
            return None
    return None


def extract_s3_industries(target_json: Dict[str, Any], limit: int = 6) -> List[str]:
    """Extract readable MOEA business item descriptions, skipping boilerplate ZZ99999 catch-all."""
    raw = target_json.get("所營事業資料")
    items: List[str] = []
    seen = set()
    if isinstance(raw, list):
        for entry in raw:
            code = ""
            desc = ""
            if isinstance(entry, (list, tuple)) and len(entry) >= 2:
                code = str(entry[0] or "").strip()
                desc = normalize_text(entry[1])
            elif isinstance(entry, dict):
                code = str(entry.get("代碼") or entry.get("Business_Item") or "").strip()
                desc = normalize_text(entry.get("說明") or entry.get("Business_Item_Desc") or entry.get("名稱"))
            elif isinstance(entry, str):
                desc = normalize_text(entry)
            if not desc or code == "ZZ99999" or "除許可業務外" in desc:
                continue
            if desc not in seen:
                seen.add(desc)
                items.append(desc)
            if len(items) >= limit:
                break
    else:
        buss_str = normalize_text(target_json.get("營業項目"))
        if buss_str:
            for part in re.split(r"[、,;；\n]+", buss_str):
                clean = normalize_text(part)
                if clean and "除許可業務外" not in clean and clean not in seen:
                    seen.add(clean)
                    items.append(clean)
                if len(items) >= limit:
                    break
    return items


def extract_s3_directors(target_json: Dict[str, Any], limit: int = 20) -> List[Dict[str, Any]]:
    raw = target_json.get("董監事名單")
    if not isinstance(raw, list):
        return []
    out: List[Dict[str, Any]] = []
    for entry in raw[:limit]:
        if not isinstance(entry, dict):
            continue
        name = normalize_text(entry.get("姓名"))
        if not name:
            continue
        item: Dict[str, Any] = {"name": name}
        title = normalize_text(entry.get("職稱"))
        if title:
            item["title"] = title
        shares = normalize_int(entry.get("出資額"))
        if shares is not None:
            item["shares"] = shares
        rep = entry.get("所代表法人")
        if isinstance(rep, list) and len(rep) >= 2 and normalize_text(rep[1]):
            item["rep"] = normalize_text(rep[1])
        elif isinstance(rep, str) and normalize_text(rep):
            item["rep"] = normalize_text(rep)
        out.append(item)
    return out


def compact_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """Drop empty strings, None, and empty lists/zeros for branches_count to minimize shard size."""
    out: Dict[str, Any] = {}
    for k, v in record.items():
        if v is None or v == "" or v == [] or v == {}:
            continue
        if k == "branches_count" and v == 0:
            continue
        out[k] = v
    return out


def parse_s3_line(line: str, kind_hint: str = "company") -> Optional[Tuple[str, Dict[str, Any]]]:
    """Parse one '<id>,<json>' line from OpenFun twcompany S3 snapshot into (tax_id, compact_record)."""
    if not line or "," not in line:
        return None
    line_id, raw_json = line.split(",", 1)
    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None

    tax_id = normalize_tax_id(line_id, data.get("id"))
    if not tax_id:
        return None

    is_business = kind_hint == "business" or ("商業名稱" in data and "公司名稱" not in data)
    name = normalize_text(data.get("公司名稱") or data.get("商業名稱"))
    if not name:
        return None

    status = normalize_text(data.get("公司狀況") or data.get("登記現況") or data.get("現況"))
    rep = normalize_text(data.get("代表人姓名") or data.get("負責人姓名"))
    addr = normalize_text(data.get("公司所在地") or data.get("地址"))
    authority = normalize_text(data.get("登記機關"))
    capital = normalize_int(data.get("資本總額(元)") or data.get("資本額(元)") or data.get("資本總額"))
    paid_in = normalize_int(data.get("實收資本額(元)") or data.get("實收資本額"))
    founded = parse_tw_date(data.get("核准設立日期"))
    updated = parse_tw_date(data.get("最後核准變更日期") or data.get("最近異動日期"))
    industries = extract_s3_industries(data, limit=6)
    directors = extract_s3_directors(data, limit=20)
    branches = data.get("分公司")
    branches_count = len(branches) if isinstance(branches, list) else 0

    record = compact_record(
        {
            "id": tax_id,
            "kind": "business" if is_business else "company",
            "name": name,
            "status": status,
            "capital": capital,
            "paid_in_capital": paid_in if (paid_in and paid_in != capital) else None,
            "rep": rep,
            "addr": addr,
            "authority": authority,
            "founded": founded,
            "updated": updated,
            "industries": industries,
            "directors": directors,
            "branches_count": branches_count,
            "sources": ["s3"],
        }
    )
    return tax_id, record


def parse_mof_row(row: Dict[str, str]) -> Optional[Tuple[str, Dict[str, Any]]]:
    """Parse one CSV row from MOF BGMOPEN1.csv into (tax_id, partial_tax_record)."""
    tax_id = normalize_tax_id(row.get("統一編號"))
    if not tax_id:
        return None
    name = normalize_text(row.get("營業人名稱"))
    if not name:
        return None

    addr = normalize_text(row.get("營業地址"))
    head_id = normalize_tax_id(row.get("總機構統一編號"))
    capital = normalize_int(row.get("資本額"))
    founded = parse_tw_date(row.get("設立日期"))
    org_type = normalize_text(row.get("組織別名稱"))
    use_inv_raw = normalize_text(row.get("使用統一發票")).upper()
    use_invoice: Optional[bool] = None
    if use_inv_raw == "Y":
        use_invoice = True
    elif use_inv_raw == "N":
        use_invoice = False

    tax_industries: List[str] = []
    seen = set()
    for suffix in ("", "1", "2", "3"):
        ind_name = normalize_text(row.get(f"名稱{suffix}"))
        if ind_name and ind_name not in seen:
            seen.add(ind_name)
            tax_industries.append(ind_name)

    rec = compact_record(
        {
            "id": tax_id,
            "kind": "tax_only",
            "name": name,
            "org_type": org_type,
            "capital": capital,
            "addr": addr,
            "founded": founded,
            "head_id": head_id,
            "use_invoice": use_invoice,
            "tax_industries": tax_industries,
            "sources": ["mof"],
        }
    )
    return tax_id, rec


def iter_mof_zip_rows(zip_path: Path) -> Iterable[Tuple[str, Dict[str, Any]]]:
    """Stream normalized records from MOF BGMOPEN1.zip."""
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_name = zf.namelist()[0]
        with zf.open(csv_name, "r") as raw_file:
            text_stream = io.TextIOWrapper(raw_file, encoding="utf-8-sig", errors="replace", newline="")
            reader = csv.DictReader(text_stream)
            for row in reader:
                parsed = parse_mof_row(row)
                if parsed is not None:
                    yield parsed


def merge_records(base: Optional[Dict[str, Any]], incoming: Dict[str, Any], sync_date: Optional[str] = None) -> Dict[str, Any]:
    """Merge an incoming MOF / GCIS / S3 record onto an existing record cleanly."""
    if not base:
        merged = dict(incoming)
        if sync_date:
            merged["synced_at"] = sync_date
        return compact_record(merged)

    merged = dict(base)
    incoming_sources = set(incoming.get("sources") or [])
    existing_sources = list(merged.get("sources") or [])
    for src in incoming.get("sources") or []:
        if src not in existing_sources:
            existing_sources.append(src)
    merged["sources"] = existing_sources

    # Kind precedence: company / business oversets tax_only
    if incoming.get("kind") in ("company", "business") or not merged.get("kind"):
        if merged.get("kind") in ("tax_only", None):
            merged["kind"] = incoming.get("kind")

    # Authoritative status/directors/industries from GCIS or S3 overwrite older values;
    # MOF updates name/addr/org_type/tax_industries/use_invoice/head_id, and fills capital/founded if missing.
    is_mof_only = incoming_sources == {"mof"}
    for field in ("name", "status", "org_type", "rep", "addr", "authority", "founded", "updated", "head_id"):
        val = incoming.get(field)
        if not val:
            continue
        if is_mof_only and field in ("founded",) and merged.get(field):
            continue
        if is_mof_only and field == "addr" and merged.get(field) and "gcis" in existing_sources:
            continue
        merged[field] = val

    if is_mof_only:
        if not merged.get("capital") and incoming.get("capital"):
            merged["capital"] = incoming["capital"]
    else:
        if incoming.get("capital"):
            merged["capital"] = incoming["capital"]
        if incoming.get("paid_in_capital"):
            merged["paid_in_capital"] = incoming["paid_in_capital"]

    if "use_invoice" in incoming and incoming["use_invoice"] is not None:
        merged["use_invoice"] = incoming["use_invoice"]
    if incoming.get("tax_industries"):
        merged["tax_industries"] = incoming["tax_industries"]
    if incoming.get("industries"):
        merged["industries"] = incoming["industries"]
    if incoming.get("directors"):
        merged["directors"] = incoming["directors"]
    if incoming.get("branches_count"):
        merged["branches_count"] = incoming["branches_count"]
    if sync_date:
        merged["synced_at"] = sync_date

    return compact_record(merged)


def write_prefix_shard(path: Path, prefix: str, records: Dict[str, Dict[str, Any]], meta: Optional[Dict[str, Any]] = None) -> int:
    """Atomically write gzipped JSON shard for a 3-digit tax-ID prefix."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: Dict[str, Any] = {
        "prefix": prefix,
        "count": len(records),
        "updated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "records": dict(sorted(records.items())),
    }
    if meta:
        payload["meta"] = meta
    tmp_path = path.with_suffix(".json.gz.tmp")
    raw_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    with gzip.open(tmp_path, "wb", compresslevel=6) as gz:
        gz.write(raw_bytes)
    os.replace(tmp_path, path)
    return path.stat().st_size


def read_prefix_shard(path: Path) -> Dict[str, Dict[str, Any]]:
    """Load `records` dict from an existing .json.gz shard, or {} if absent."""
    if not path.exists():
        return {}
    with gzip.open(path, "rb") as gz:
        data = json.loads(gz.read().decode("utf-8"))
    records = data.get("records")
    return records if isinstance(records, dict) else {}


def fetch_gcis_json(endpoint_id: str, filter_expr: str, timeout: int = 15) -> List[Dict[str, Any]]:
    """Query MOEA GCIS Open Data API safely."""
    params = urllib.parse.urlencode({"$format": "json", "$filter": filter_expr})
    url = f"{GCIS_API_BASE}/{endpoint_id}?{params}"
    req = urllib.request.Request(url, headers={"User-Agent": "twcompany-actions-probe/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", errors="replace").strip()
    if not body:
        return []
    data = json.loads(body)
    return data if isinstance(data, list) else []


def fetch_gcis_company(tax_id: str, include_directors: bool = True, include_items: bool = True) -> Optional[Dict[str, Any]]:
    """Fetch normalized company (or fallback business) record from MOEA GCIS Open Data API."""
    nid = normalize_tax_id(tax_id)
    if not nid:
        return None
    basics = fetch_gcis_json(GCIS_ENDPOINTS["company_basic"], f"Business_Accounting_NO eq {nid}")
    if not basics:
        return None
    b = basics[0]
    capital = normalize_int(b.get("Capital_Stock_Amount"))
    paid_in = normalize_int(b.get("Paid_In_Capital_Amount"))
    record: Dict[str, Any] = {
        "id": nid,
        "kind": "company",
        "name": normalize_text(b.get("Company_Name")),
        "status": normalize_text(b.get("Company_Status_Desc")),
        "capital": capital,
        "paid_in_capital": paid_in if (paid_in and paid_in != capital) else None,
        "rep": normalize_text(b.get("Responsible_Name")),
        "addr": normalize_text(b.get("Company_Location")),
        "authority": normalize_text(b.get("Register_Organization_Desc")),
        "founded": parse_tw_date(b.get("Company_Setup_Date")),
        "updated": parse_tw_date(b.get("Change_Of_Approval_Data")),
        "sources": ["gcis"],
    }

    if include_items:
        try:
            items = fetch_gcis_json(GCIS_ENDPOINTS["company_items"], f"Business_Accounting_NO eq {nid}")
            descs: List[str] = []
            seen = set()
            for item in items:
                code = normalize_text(item.get("Business_Item"))
                desc = normalize_text(item.get("Business_Item_Desc"))
                if not desc or code == "ZZ99999" or "除許可業務外" in desc:
                    continue
                if desc not in seen:
                    seen.add(desc)
                    descs.append(desc)
                if len(descs) >= 6:
                    break
            if descs:
                record["industries"] = descs
        except Exception:
            pass

    if include_directors:
        try:
            dirs = fetch_gcis_json(GCIS_ENDPOINTS["company_directors"], f"Business_Accounting_NO eq {nid}")
            cleaned: List[Dict[str, Any]] = []
            for d in dirs[:20]:
                dname = normalize_text(d.get("Person_Name"))
                if not dname:
                    continue
                entry: Dict[str, Any] = {"name": dname}
                title = normalize_text(d.get("Person_Position_Name"))
                if title:
                    entry["title"] = title
                shares = normalize_int(d.get("Person_Shareholding"))
                if shares is not None:
                    entry["shares"] = shares
                juristic = normalize_text(d.get("Juristic_Person_Name"))
                if juristic:
                    entry["rep"] = juristic
                cleaned.append(entry)
            if cleaned:
                record["directors"] = cleaned
        except Exception:
            pass

    return compact_record(record)
