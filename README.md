# twcompany-actions-probe

免後端、開源累積式 **台灣公司登記 ＋ 財政部稅籍營業人** 分片倉儲（GitHub Actions 自動每日更新）。

所有資料依統一編號前 3 碼分片（`data/by_prefix/000.json.gz` ～ `999.json.gz`，共 1,000 個 gzipped JSON 檔），可直接從瀏覽器透過 `DecompressionStream('gzip')` 或從 Python / Node.js 讀取，免打穿 CAPTCHA、不依賴付費 API Key。

## 資料來源與授權歸屬（Attribution）

1. **g0v / OpenFun 歐噴有限公司 [`openfunltd/twcompany`](https://github.com/openfunltd/twcompany)（BSD License）**
   - 歷史公司、商業、分公司與董監事快照（S3 公開匯出檔）與欄位設計參考。
2. **財政部財政資訊中心 — [全國營業（稅籍）登記資料集 `BGMOPEN1.zip`](https://eip.fia.gov.tw/data/BGMOPEN1.zip)**
   - 每日更新全台營業人（含公司、商號、獨資、非營利／純稅籍單位）、實收資本／登記資本、組織別、統一發票使用註記與稅籍行業分類。
3. **經濟部商業發展署 — 商工登記開放資料 API (`data.gcis.nat.gov.tw`)**
   - 每日針對新增或異動公司統編自動補齊登記現況、董監事明細與核准變更日期。

政府開放資料依「[政府資料開放授權條款－第1版](https://data.gov.tw/license)」釋出。

## 目錄結構

- `data/by_prefix/<000..999>.json.gz` — 依統編前 3 碼分片的公司與稅籍完整資料（`records[tax_id]`）。
- `data/manifest.json` — 倉儲總筆數、來源最後更新時間與各分片統計。
- `data/recent_changes.json.gz` — 最近 5,000 筆新設／異動統編異動紀錄。
- `scripts/build_full.py` — 首次或定期完整重建（依首碼 `0..9` 串流處理 S3 + `BGMOPEN1.zip`，記憶體低於 500 MB）。
- `scripts/sync_daily.py` — GitHub Actions 每日增量同步（比對 `BGMOPEN1.zip` 差異＋透過 GCIS 開放 API 補齊新設／異動公司詳情）。

## 本機執行與測試

```bash
python3 -m unittest discover -s scripts -p "test_*.py" -v
```
