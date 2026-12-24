import gzip
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_full  # noqa: E402
import sync_daily  # noqa: E402
import twcompany_lib  # noqa: E402


def make_mof_zip(zip_path: Path, rows: list[str]) -> None:
    header = "營業地址,統一編號,總機構統一編號,營業人名稱,資本額,設立日期,組織別名稱,使用統一發票,行業代號,名稱,行業代號1,名稱1,行業代號2,名稱2,行業代號3,名稱3"
    csv_body = "\n".join([header, "24-DEC-26,,,,,,,,,,,,,,,", *rows]) + "\n"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("BGMOPEN1.csv", csv_body.encode("utf-8-sig"))


class TwcompanyProbeTests(unittest.TestCase):
    def test_normalization_and_tw_dates(self):
        self.assertEqual(twcompany_lib.normalize_tax_id("5"), "00000005")
        self.assertEqual(twcompany_lib.normalize_tax_id(" 2453-6806 "), "24536806")
        self.assertIsNone(twcompany_lib.normalize_tax_id("123456789"))
        self.assertEqual(twcompany_lib.parse_tw_date("1030415"), "2014-04-15")
        self.assertEqual(twcompany_lib.parse_tw_date("0400711"), "1951-07-11")
        self.assertEqual(twcompany_lib.parse_tw_date({"year": 2026, "month": 12, "day": 1}), "2026-12-01")

    def test_parse_s3_preserves_dissolved_and_directors(self):
        line = "00000006," + json.dumps(
            {
                "id": "6",
                "公司名稱": "測試已解散有限公司",
                "公司狀況": "解散",
                "資本總額(元)": "3,000,000",
                "代表人姓名": "陳大華",
                "公司所在地": "臺北市中正區",
                "核准設立日期": {"year": 2010, "month": 2, "day": 3},
                "最後核准變更日期": {"year": 2025, "month": 9, "day": 1},
                "所營事業資料": [["I301010", "資訊軟體服務業"], ["ZZ99999", "除許可業務外..."]],
                "董監事名單": [{"職稱": "董事", "姓名": "陳大華", "出資額": 300000}],
            },
            ensure_ascii=False,
        )
        parsed = twcompany_lib.parse_s3_line(line)
        self.assertIsNotNone(parsed)
        tid, rec = parsed
        self.assertEqual(tid, "00000006")
        self.assertEqual(rec["status"], "解散")
        self.assertEqual(rec["founded"], "2010-02-03")
        self.assertEqual(rec["industries"], ["資訊軟體服務業"])
        self.assertEqual(rec["directors"][0]["shares"], 300000)

    def test_full_build_and_daily_sync_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            cache_dir = root / ".cache"
            cache_dir.mkdir(parents=True)

            # Seed S3 cache for digit 2
            s3_dir = cache_dir / "s3"
            s3_dir.mkdir(parents=True)
            s3_line = "24536806," + json.dumps(
                {
                    "id": "24536806",
                    "公司名稱": "五倍紅寶石股份有限公司",
                    "公司狀況": "核准設立",
                    "資本總額(元)": "10,000,000",
                    "實收資本額(元)": "5,656,760",
                    "代表人姓名": "鄧慕凡",
                    "公司所在地": "臺北市中正區襄陽路6號6樓",
                    "核准設立日期": {"year": 2014, "month": 4, "day": 15},
                    "所營事業資料": [["I301010", "資訊軟體服務業"]],
                    "董監事名單": [{"職稱": "董事長", "姓名": "鄧慕凡", "出資額": 200000}],
                },
                ensure_ascii=False,
            )
            with gzip.open(s3_dir / "20000000.json.gz", "wt", encoding="utf-8") as gz:
                gz.write(s3_line + "\n")
            with gzip.open(s3_dir / "bussiness-20000000.json.gz", "wt", encoding="utf-8") as gz:
                gz.write("")

            # Seed MOF zip
            make_mof_zip(
                cache_dir / "BGMOPEN1.zip",
                [
                    '"臺北市中正區襄陽路６號６樓",24536806,,"五倍紅寶石股份有限公司",5656760,1030416,股份有限公司,Y,620199,其他電腦程式設計,,,,,,',
                    '"南投縣中寮鄉",38965019,,"原味商行",100000,1040413,獨資,N,472927,豆類製品零售,,,,,,',
                ],
            )

            with (
                mock.patch.object(build_full, "fetch_last_modified", return_value="Wed, 23 Dec 2026 21:11:52 GMT"),
                mock.patch.object(build_full, "download_file", return_value="Wed, 23 Dec 2026 21:11:52 GMT"),
            ):
                manifest = build_full.build_warehouse(
                    data_dir,
                    cache_dir,
                    refresh_mof=False,
                    refresh_s3=False,
                    cleanup_s3=False,
                    digits=[2],
                )
            self.assertEqual(manifest["total_records"], 1)
            shard_245 = twcompany_lib.read_prefix_shard(data_dir / "by_prefix" / "245.json.gz")
            self.assertIn("24536806", shard_245)
            self.assertEqual(shard_245["24536806"]["tax_industries"], ["其他電腦程式設計"])
            self.assertEqual(shard_245["24536806"]["founded"], "2014-04-15")
            self.assertEqual(shard_245["24536806"]["sources"], ["s3", "mof"])

            # Now simulate next day MOF adding a brand new company 29999999
            make_mof_zip(
                cache_dir / "BGMOPEN1.zip",
                [
                    '"臺北市中正區襄陽路６號６樓",24536806,,"五倍紅寶石股份有限公司",5656760,1030416,股份有限公司,Y,620199,其他電腦程式設計,,,,,,',
                    '"新竹市東區",29999999,,"竹科新創股份有限公司",2000000,1151223,股份有限公司,Y,620111,電腦軟體設計,,,,,,',
                ],
            )

            def fake_gcis(tid: str):
                if tid == "29999999":
                    return {
                        "id": "29999999",
                        "kind": "company",
                        "name": "竹科新創股份有限公司",
                        "status": "核准設立",
                        "capital": 2000000,
                        "rep": "林新創",
                        "founded": "2026-12-23",
                        "sources": ["gcis"],
                    }
                return None

            with mock.patch.object(sync_daily, "fetch_mof_zip", return_value="Thu, 24 Dec 2026 01:00:00 GMT"):
                manifest2 = sync_daily.run_daily_sync(
                    data_dir,
                    cache_dir,
                    gcis_limit=10,
                    gcis_delay=0,
                    refresh_mof=False,
                    gcis_fetcher=fake_gcis,
                )
            self.assertEqual(manifest2["total_records"], 2)
            self.assertEqual(manifest2["last_daily_sync"]["new_mof_count"], 1)
            self.assertEqual(manifest2["last_daily_sync"]["gcis_enriched"], 1)

            shard_299 = twcompany_lib.read_prefix_shard(data_dir / "by_prefix" / "299.json.gz")
            self.assertEqual(shard_299["29999999"]["rep"], "林新創")
            self.assertEqual(shard_299["29999999"]["sources"], ["mof", "gcis"])

            with gzip.open(data_dir / "recent_changes.json.gz", "rb") as gz:
                recent = json.loads(gz.read().decode("utf-8"))
            self.assertEqual(recent["count"], 1)
            self.assertEqual(recent["changes"][0]["id"], "29999999")


if __name__ == "__main__":
    unittest.main()
