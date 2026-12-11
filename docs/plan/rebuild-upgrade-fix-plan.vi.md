# KẾ HOẠCH TÁI TẠO – NÂNG CẤP – SỬA LỖI
## Dự án: Stock ETL/ELT Pipeline (`Final_ETL_App-main`)

| Thuộc tính | Giá trị |
|---|---|
| Phiên bản kế hoạch | 1.0 |
| Ngày lập | 2026-12-11 |
| Trạng thái | Draft để xác nhận |
| Phạm vi | Toàn bộ `etl-app/` (26 file mã nguồn + SQL + notebook + data mẫu); triển khai **Full M0–M9** |
| Mục tiêu | Tái tạo pipeline chạy được, sửa lỗi nghiêm trọng, nâng cấp chuẩn Data Engineering, giữ tương thích API/Power BI |
| Đối tượng | Người học tự triển khai (blueprint định hướng, không sinh mã thay thế) |

> **Ghi chú về hai file blueprint đính kèm:** `rebuild_blueprint.md` và `rebuild_blueprint_vi.md` ở trạng thái `DEGRADED`, được tổng hợp khi context bị nén và **chưa đối chiếu nội dung file thật** (Phase 1 "kiểm kê" vẫn là giả thuyết). Kế hoạch này **đã đọc trực tiếp toàn bộ 26 file nguồn**, nên thay thế Phase 1 giả thuyết bằng **kiểm kê có bằng chứng** và giữ lại cấu trúc phase/task tốt của blueprint.

---

## 0. TÓM TẮT ĐIỀU HÀNH

### 0.1 Kết luận từ kiểm kê thực tế

Dự án là một pipeline dữ liệu chứng khoán end-to-end gồm 2 tuyến:

1. **ETL → PostgreSQL**: `SEC-API` (companies) + `Alpha Vantage MARKET_STATUS` (markets) → transform → PostgreSQL `datasource` (5 bảng chuẩn hoá).
2. **ELT → Data Warehouse**: `Alpha Vantage NEWS_SENTIMENT` + `Polygon OHLC` + PostgreSQL companies → JSON/Parquet → HDFS → Spark → DuckDB star schema (7 bảng) → Flask API.

Điểm mạnh: phân tầng ETL/ELT rõ, star schema hợp lý, có Airflow + API + notebook phân tích.

Điểm chặn nghiêm trọng nhất:
- **Lộ secrets** (5 loại API key + mật khẩu DB) trong source.
- **Side-effect khi import module** khiến Airflow crawl/nạp dữ liệu ngay lúc parse DAG.
- **`Datawarehouse.sql` sai cú pháp** (dấu phẩy thừa) → không tạo được DW.
- **Pipeline companies bị đứt**: script HDFS upload phần companies bị comment, nên `dim_companies` không có nguồn.
- **Hardcode đường dẫn `/home/anhcu/...`** ở 100% script → không chạy được ở máy khác.
- **Không idempotent**: chạy lại sinh bản ghi trùng ở `dim_companies`, facts join sai theo `title`.

### 0.2 Mục tiêu SMART

| Mục tiêu | Đo lường |
|---|---|
| Chạy lại được trên máy sạch | `git clone` → `make setup && make up && make test` xanh trong < 15 phút |
| Bảo mật | 0 secret/path tuyệt đối trong mã; `gitleaks`/`detect-secrets` pass |
| Idempotent | Chạy ETL & ELT 2 lần liên tiếp: số dòng không đổi |
| Tương thích | 7 endpoint API giữ nguyên path + JSON key cốt lõi cho Power BI |
| Chất lượng | Có kiểm tra uniqueness/not-null/FK/freshness; e2e test trên fixtures |
| Tái lập lịch sử | Backfill được toàn bộ dữ liệu mẫu 11/06–01/07/2024 |

### 0.3 Nguyên tắc thiết kế

1. **Legacy bất biến**: giữ `etl-app/` nguyên trạng làm `legacy/` chỉ đọc; mã mới nằm ở thư mục riêng.
2. **Config, không hardcode**: mọi secret/path/ngưỡng đọc từ env + `config/pipeline.yaml`.
3. **Pure import**: module không được gọi API/DB khi import; entrypoint đặt trong `if __name__ == "__main__"` hoặc task function.
4. **Idempotent by natural key**: Postgres `ON CONFLICT`, DuckDB `DELETE+INSERT` trong transaction.
5. **Raw trước, transform sau**: luôn lưu payload thô có timestamp để replay/backfill.
6. **Một file – một trách nhiệm**, bỏ hậu tố `_1/_2/_3`.
7. **Local-first**: mặc định Data Lake = thư mục Parquet cục bộ; HDFS/Spark là adapter tùy chọn.

---

## 1. KIỂM KÊ HIỆN TRẠNG (ĐÃ XÁC MINH)

### 1.1 Danh mục file nguồn thực tế (26 file, khớp `file_blocks: 26` của blueprint)

| # | Đường dẫn | Vai trò |
|---|---|---|
| 1 | `etl-app/api_to_dw.py` | Flask API đọc DuckDB (7 endpoint) |
| 2 | `etl-app/backend/scripts/extract/crawl_companies.py` | Extract SEC-API companies (NASDAQ/NYSE) |
| 3 | `etl-app/backend/scripts/extract/crawl_markets.py` | Extract Alpha Vantage MARKET_STATUS |
| 4 | `etl-app/backend/scripts/load/load_json_to_db_1.py` | Load regions/industries/sicindustries |
| 5 | `etl-app/backend/scripts/load/load_json_to_db_2.py` | Load exchanges |
| 6 | `etl-app/backend/scripts/load/load_json_to_db_3.py` | Load companies |
| 7 | `etl-app/backend/scripts/transform/transform_to_database_1.py` | Transform regions/industries/sicindustries |
| 8 | `etl-app/backend/scripts/transform/transform_to_database_2.py` | Transform exchanges (cần bảng regions) |
| 9 | `etl-app/backend/scripts/transform/transform_to_database_3.py` | Transform companies |
| 10 | `etl-app/elt/scripts/extract/crawl_news.py` | Extract NEWS_SENTIMENT theo khung giờ |
| 11 | `etl-app/elt/scripts/extract/crawl_ohlcs.py` | Extract Polygon OHLC theo ngày |
| 12 | `etl-app/elt/scripts/extract/extract_db_to_parquet.sql` | Query companies join 4 bảng dimension |
| 13 | `etl-app/elt/scripts/load/load_api_to_parquet.py` | JSON → Parquet (news + ohlc) |
| 14 | `etl-app/elt/scripts/load/load_db_to_parquet.py` | PostgreSQL → Parquet (companies) |
| 15 | `etl-app/elt/scripts/load/load_parquet_to_hdfs.sh` | Upload Parquet → HDFS |
| 16 | `etl-app/elt/scripts/transform/transform_to_datawarehouse_1.py` | Parquet companies → `dim_companies` |
| 17 | `etl-app/elt/scripts/transform/transform_to_datawarehouse_2.py` | Parquet OHLC → `dim_time` + `fact_candles` |
| 18 | `etl-app/elt/scripts/transform/transform_to_datawarehouse_3.py` | Parquet news → `dim_topics/dim_news/fact_news_*` |
| 19 | `etl-app/schedule/etl_to_db.py` | DAG `ETL_to_Database` |
| 20 | `etl-app/schedule/elt_to_dw.py` | DAG `ELT_to_Data_Warehouse` |
| 21 | `etl-app/SQL/config_db/Datasource.sql` | DDL PostgreSQL (5 bảng + 5 index) |
| 22 | `etl-app/SQL/config_dw/config_dw.py` | Tạo DB DuckDB (xoá file cũ) |
| 23 | `etl-app/SQL/config_dw/Datawarehouse.sql` | DDL DuckDB (7 bảng + 7 sequence) |
| 24 | `etl-app/SQL/config_dw/droptable.py` | Tạo lại `fact_candles` |
| 25 | `etl-app/SQL/config_dw/select.py` | Script kiểm tra nhanh 7 bảng |
| 26 | `README.md` | Changelog dự án (không phải README kỹ thuật) |

Ngoài ra: `notebook/analyse.ipynb`, `datawarehouse.duckdb`, `__pycache__`, và ~270 MB dữ liệu mẫu.

### 1.2 Bảng PostgreSQL `datasource` (5 bảng)

| Bảng | PK | UNIQUE / FK | Ghi chú kiểm kê |
|---|---|---|---|
| `regions` | `region_id` | `region_name` UNIQUE | `region_local_open/close TIME` |
| `industries` | `industry_id` | `(industry_name, industry_sector)` | |
| `sicindustries` | `sic_id INT` | `(sic_industry, sic_sector)` | **Sai kiểu**: mã SIC phải là text để giữ số 0 đầu |
| `exchanges` | `exchange_id` | `exchange_name`; FK → `regions` | Cột `company_update_time_stamp` **đặt sai tên** |
| `companies` | `company_id` | `(company_ticket, company_is_delisted)`; FK → exchanges/industries/sicindustries | `company_sic_id INT` |

### 1.3 Bảng DuckDB `datawarehouse` (7 bảng)

| Nhóm | Bảng | Vấn đề chính |
|---|---|---|
| Dim | `dim_time` | `quarter VARCHAR(10)`; `date` không UNIQUE; ngày lưu tiếng Anh |
| Dim | `dim_companies` | DDL có **dấu phẩy thừa**; không UNIQUE `company_ticket`; mỗi lần chạy INSERT thêm bản ghi |
| Dim | `dim_topics` | `topic_name` UNIQUE (ổn) |
| Dim | `dim_news` | `new_url` không UNIQUE; `new_authors VARCHAR[]`; `new_time_published CHAR(15)` |
| Fact | `fact_candles` | `candle_volume INTEGER` dễ overflow; `candle_time_stamp CHAR(15)` là epoch ms; không UNIQUE theo (company, date) |
| Fact | `fact_news_topics` | Không UNIQUE; join facts qua `new_title` gây cartesian |
| Fact | `fact_news_companies` | Không UNIQUE; join qua `new_title` |

### 1.4 API hiện tại (7 endpoint, tất cả GET)

| Endpoint | Tham số | Nguồn | Ghi chú |
|---|---|---|---|
| `/dim_time` | – | `dim_time` | Trả toàn bảng |
| `/dim_companies` | – | `dim_companies` | Chọn 10 cột |
| `/dim_topics` | – | `dim_topics` | Trả toàn bảng |
| `/dim_news` | – | `dim_news` | Chọn 7 cột |
| `/fact_news_companies` | – | `fact_news_companies` | Trả toàn bảng |
| `/fact_news_topics` | – | `fact_news_topics` | Trả toàn bảng |
| `/fact_candles` | `candles_time_id` (bắt buộc, int) | `fact_candles` | Trả 400 nếu thiếu/sai kiểu |

Chạy `host='0.0.0.0', port=5000`; không auth, không phân trang, không `/health`.

### 1.5 DAG, cron, phụ thuộc

| DAG | Cron | Task chính | Vấn đề |
|---|---|---|---|
| `ETL_to_Database` | `1 0 * * *` (00:01) | crawl → transform → load (3 nhóm) | `crawl_markets` join vào `transform_to_database_1`; chạy tuần tự đúng FK |
| `ELT_to_Data_Warehouse` | `1 1 * * *` (01:01) | crawl news/ohlc → parquet → hdfs → 3 transform DW | Không có sensor chờ ETL; import module gây side-effect |

### 1.6 Nguồn dữ liệu & khối lượng mẫu

| Nguồn | Dữ liệu | Khối lượng mẫu |
|---|---|---|
| SEC-API | Companies NASDAQ/NYSE | 28.206 dòng/ngày × 6 ngày |
| Alpha Vantage | MARKET_STATUS | 16 region/ngày × 6 ngày |
| Alpha Vantage | NEWS_SENTIMENT | ~992 tin/ngày × 21 ngày |
| Polygon | OHLC grouped | ~vài nghìn mã/ngày × 20 ngày |

Dữ liệu mẫu nằm tại `backend/data/{raw,processed}` và `elt/data/{raw,completed}`; có thể dùng làm fixtures/backfill.

### 1.7 Luồng end-to-end thực tế

```mermaid
flowchart LR
  SEC[SEC-API companies] --> ETLX[ETL extract]
  AV1[Alpha Vantage markets] --> ETLX
  ETLX --> ETLT[transform 1/2/3]
  ETLT --> ETLL[load json_to_db 1/2/3]
  ETLL --> PG[(PostgreSQL datasource)]

  PG --> EXT[extract_db_to_parquet.sql]
  EXT --> PQP[Parquet companies]
  AV2[Alpha Vantage news] --> NEWSJSON[JSON news]
  POL[Polygon OHLC] --> OHLCJSON[JSON ohlc]
  NEWSJSON --> PQN[Parquet news]
  OHLCJSON --> PQO[Parquet ohlc]
  PQP --> HDFS[(HDFS datalake)]
  PQN --> HDFS
  PQO --> HDFS
  HDFS --> SPARK[Spark transform]
  SPARK --> DUCK[(DuckDB datawarehouse)]
  DUCK --> API[Flask API :5000]
  API --> PBI[Power BI]
```

---

## 2. SỔ LỖI & NỢ KỸ THUẬT (DEFECT REGISTER)

Mức độ: 🔴 Critical / 🟠 High / 🟡 Medium.

| ID | Mức | Bằng chứng (file:dòng) | Tác động | Cách sửa | Kiểm thử |
|---|---|---|---|---|---|
| BUG-01 | 🔴 | `crawl_companies.py:7`, `crawl_markets.py:8`, `crawl_news.py:25`, `crawl_ohlcs.py:9`, `load_json_to_db_*.py:45-50`, `load_db_to_parquet.py:28-34` | Lộ API key + mật khẩu DB | Rotate key; `pydantic-settings` đọc env; `.env.example`; secret scan CI | `test_settings_missing_env`, gitleaks |
| BUG-02 | 🔴 | Toàn bộ script: `/home/anhcu/Final_ETL_App/...` | Không chạy được ở máy khác | `PROJECT_ROOT`/`DATA_ROOT`/`LAKE_ROOT` từ config; pathlib | grep no absolute path; test chạy temp dir |
| BUG-03 | 🔴 | `crawl_news.py:73`, `crawl_ohlcs.py:42`, `load_api_to_parquet.py:70`, `transform_to_datawarehouse_{1,2,3}.py` cuối file | Airflow parse DAG → crawl/nạp ngay, chạy trùng/treo | Bỏ lệnh gọi ở module scope; viết `main()`; task gọi hàm | `test_dag_bag_import_no_side_effect` |
| BUG-04 | 🔴 | `Datawarehouse.sql:35-36` | `CREATE TABLE dim_companies` fail | Xoá dấu phẩy thừa | Chạy DDL trên DuckDB temp |
| BUG-05 | 🔴 | `load_parquet_to_hdfs.sh:7-22` (comment) | Companies Parquet không lên HDFS → `dim_companies` rỗng/không nguồn | Upload đủ 3 nhánh; viết `lake.sync()` | E2E assert `dim_companies > 0` |
| BUG-06 | 🔴 | `transform_to_datawarehouse_1.py:54-82` | `dim_companies` nhân bản mỗi lần chạy | Upsert theo `company_ticket` hoặc staging+delete insert | Chạy 2 lần, count không đổi |
| BUG-07 | 🟠 | `transform_to_datawarehouse_3.py:148-150,183-184` | Join facts theo `new_title` → sai/cartesian khi trùng tiêu đề | Join theo `new_url` hoặc `new_id`; thêm UNIQUE `new_url` | Fixture 2 tin trùng title khác url |
| BUG-08 | 🟠 | `get_latest_file_in_directory` ở mọi load/transform | Fail 1 ngày → mất dữ liệu ngày đó | Xử lý tất cả file chưa có `_SUCCESS`; backfill theo `run_date` | Test 2 file, cả 2 được nạp |
| BUG-09 | 🟠 | `crawl_news.py:46-53` | Logic 3 khung giờ + limit 1000 dễ mất/trùng tin | Đơn giản hoá: query theo `time_from/time_to`, phân trang, dedupe theo url | Unit test các nhánh total |
| BUG-10 | 🟠 | `crawl_markets.py:12-13`, `crawl_news.py:38-41`, `crawl_ohlcs.py:19-23` | Không check HTTP status/JSON key → crash mơ hồ | `http_client` retry/backoff; validate schema; raise lỗi rõ | Mock 429/500/timeout |
| BUG-11 | 🟠 | `Datasource.sql:22,26,43`; `transform_to_database_3.py:82` | `sic_id INT` mất leading zero; UNIQUE sai (industry,sector) | `sic_id VARCHAR(10)`, PK; `company_sic_id VARCHAR(10)` | Fixture sic `"0100"` giữ nguyên |
| BUG-12 | 🟡 | `Datasource.sql:33` | Cột timestamp đặt sai tên `company_*` trong `exchanges` | Đổi `exchange_update_time_stamp` (migration note) | DDL/type test |
| BUG-13 | 🟠 | `etl_to_db.py:37`, `elt_to_dw.py:40` | ELT 01:01 không chờ ETL 00:01 → race | `ExternalTaskSensor` hoặc `TriggerDagRunOperator`/parent DAG | DAG dependency test |
| BUG-14 | 🟡 | `load_json_to_db_*.py:53-55` | Insert từng dòng, chậm | `psycopg2.extras.execute_values`/`COPY` | Benchmark 28k dòng |
| BUG-15 | 🟠 | `Datawarehouse.sql:51`; pandas→Arrow | `VARCHAR[]` dễ lỗi qua Arrow | Lưu `TEXT` JSON hoặc `VARCHAR[]` native qua pyarrow list | Contract test authors |
| BUG-16 | 🟡 | `Datawarehouse.sql:12-17` | `quarter VARCHAR`, thứ tiếng Anh | `quarter INTEGER`; map thứ/tháng theo locale hoặc giữ ISO | DDL + fixture |
| BUG-17 | 🟡 | `transform_to_datawarehouse_2.py:32-46` | Hàm `is_parquet_file_empty` đảo nghĩa | Đổi tên `is_nonempty` hoặc sửa return | Unit test 2 chiều |
| BUG-18 | 🟠 | `Datawarehouse.sql:64,70` | `volume INTEGER` overflow; timestamp là epoch ms nhưng CHAR(15) | `BIGINT` + `candle_epoch_ms BIGINT` + `TIMESTAMPTZ` | Fixture volume > 2^31 |
| BUG-19 | 🟠 | `api_to_dw.py:181` | Không auth/pagination/health; bind 0.0.0.0 | App factory; `limit/offset`; `/health`; API key tùy chọn | Contract test 4xx, pagination |
| BUG-20 | 🟠 | `crawl_news.py:41` `["feed"]`; `crawl_markets.py:13` `["markets"]` | KeyError khi API trả lỗi/rate limit | Validate response + message lỗi | Mock thiếu key |
| BUG-21 | 🟡 | `transform_to_database_1.py:46` `dropna()` | Drop oan công ty thiếu industry/currency | Chỉ drop theo cột bắt buộc; giữ nullable hợp lệ | Fixture null industry |
| BUG-22 | 🟡 | `transform_to_database_2.py:93-105` | Phụ thuộc ngầm vào DB đã có `regions` | Đọc regions từ cùng payload hoặc đảm bảo pipeline order rõ | Integration order test |
| BUG-23 | 🟡 | `load_parquet_to_hdfs.sh:29` `ls -t` | Chỉ upload file mới nhất, không atomic/partition | `lake.sync()` theo partition, ghi tmp+rename | Test 2 partition |
| BUG-24 | 🟠 | `config_dw.py:8-9` | Xoá DB mỗi lần chạy → mất dữ liệu | `--reset` flag tường minh; mặc định `CREATE IF NOT EXISTS` | Test không mất data |
| BUG-25 | 🟠 | Không có `requirements/pyproject/Docker/CI` | Không tái lập | Thêm `pyproject.toml`, lock, Docker Compose, GitHub Actions | CI xanh |
| BUG-26 | 🟡 | `.pyc`, `datawarehouse.duckdb`, 270 MB data trong repo | Repo nặng, khó clone | `.gitignore`; chuyển data mẫu sang `tests/fixtures` (subset) + DVC/ghi chú | Repo size check |
| BUG-27 | 🟡 | `notebook/analyse.ipynb` path tuyệt đối | Notebook không chạy máy khác | Dùng `settings`/env | Smoke chạy notebook |
| BUG-28 | 🟡 | `extract_db_to_parquet.sql:26-28` | Hardcode `CURRENT_DATE`, chỉ lấy đúng ngày | Tham số hoá `run_date`/`start_date,end_date` | Test backfill 2 ngày |

---

## 3. KIẾN TRÚC ĐÍCH

### 3.1 Sơ đồ thành phần

```mermaid
flowchart TB
  subgraph Sources
    SEC[SEC-API]
    AV[Alpha Vantage]
    POL[Polygon]
  end

  subgraph Pipeline
    EX[extract/*]
    RAW[(Raw Zone JSON)]
    TR[transform/*]
    CUR[(Curated Zone Parquet)]
    LD[load/postgres]
    WH[load/warehouse]
    Q[data quality]
  end

  subgraph Stores
    PG[(PostgreSQL datasource)]
    DUCK[(DuckDB warehouse)]
    LAKE[(Lake: local/HDFS)]
  end

  SEC --> EX
  AV --> EX
  POL --> EX
  EX --> RAW
  RAW --> TR
  TR --> CUR
  CUR --> LAKE
  LD --> PG
  CUR --> WH
  WH --> DUCK
  Q -.-> TR
  Q -.-> WH

  subgraph Serving
    API[Flask API]
    PBI[Power BI]
    NB[Notebook]
  end
  DUCK --> API --> PBI
  DUCK --> NB
```

### 3.2 Cấu trúc repo đích

Tạo mới thư mục `stock-pipeline/` (song song `etl-app/` cũ = legacy). Không sửa `etl-app/`.

```text
stock-pipeline/
├── pyproject.toml
├── requirements.lock.txt          # hoặc uv.lock
├── .env.example
├── .gitignore
├── .pre-commit-config.yaml
├── Makefile
├── README.md
├── docker-compose.yml             # postgres + api (+ airflow optional)
├── config/
│   ├── settings.py                # pydantic-settings, không hardcode
│   ├── pipeline.yaml              # source, schedule, paths, lake backend
│   └── logging.yaml
├── sql/
│   ├── postgres/001_schema.sql
│   ├── postgres/002_indexes.sql
│   ├── duckdb/001_ddl.sql
│   ├── duckdb/002_indexes.sql
│   ├── duckdb/003_marts.sql
│   └── extract/companies_snapshot.sql
├── src/stock_pipeline/
│   ├── __init__.py
│   ├── config.py
│   ├── common/
│   │   ├── logging.py
│   │   ├── http.py                # timeout, retry, backoff, rate-limit
│   │   ├── db.py                  # psycopg/duckdb connection
│   │   ├── io.py                  # atomic json/parquet write
│   │   ├── dates.py
│   │   └── quality.py
│   ├── extract/
│   │   ├── sec_api.py
│   │   ├── alpha_vantage.py       # markets
│   │   ├── alpha_vantage_news.py
│   │   └── polygon.py
│   ├── transform/
│   │   ├── reference.py           # regions, industries, sicindustries
│   │   ├── exchanges.py
│   │   ├── companies.py
│   │   ├── news.py
│   │   └── ohlc.py
│   ├── load/
│   │   ├── postgres.py            # upsert, execute_values
│   │   ├── lake.py                # StorageBackend: LocalFS | HDFS
│   │   └── warehouse.py           # DuckDB upsert/replace
│   ├── pipeline/
│   │   ├── etl_to_database.py
│   │   └── elt_to_warehouse.py
│   ├── api/
│   │   ├── app.py
│   │   ├── routes/{dimensions,facts,health}.py
│   │   └── repositories/duckdb_repo.py
│   └── orchestration/dags/
│       ├── etl_to_database.py
│       └── elt_to_warehouse.py
├── tests/
│   ├── conftest.py
│   ├── fixtures/{sec_api,alpha_vantage,polygon,news}/
│   ├── unit/
│   ├── integration/
│   ├── contract/
│   └── e2e/
├── notebooks/analyse.ipynb
└── scripts/{backfill.py,init_db.py,parity_check.py}
```

### 3.3 Cấu hình (12-factor)

`.env.example`:

```dotenv
# Sources
SEC_API_TOKEN=
ALPHA_VANTAGE_API_KEY=
POLYGON_API_KEY=
ALPHA_VANTAGE_BASE_URL=https://www.alphavantage.co/query
POLYGON_BASE_URL=https://api.polygon.io
SEC_API_BASE_URL=https://api.sec-api.io

# Postgres
PGHOST=localhost
PGPORT=5432
PGDATABASE=datasource
PGUSER=stock
PGPASSWORD=change_me

# Warehouse / lake
DUCKDB_PATH=./data/warehouse.duckdb
DATA_ROOT=./data
LAKE_BACKEND=local          # local | hdfs
LAKE_ROOT=./data/lake
HDFS_URI=hdfs://localhost:9000
HDFS_USER=stock

# API
API_HOST=127.0.0.1
API_PORT=5000
API_KEY=                     # để trống = không bắt buộc (dev)
API_PAGE_LIMIT=500

# Pipeline
RUN_TZ=UTC
ETL_CRON=1 0 * * *
ELT_CRON=30 1 * * *
DEBUG_ARTIFACTS=false
```

`config/pipeline.yaml` khai báo source → transform → target, ngưỡng quality, mapping cột; cho phép thêm nguồn/bảng mà không sửa code.

### 3.4 Data Lake layout (raw → staged → curated)

```text
data/lake/
├── raw/
│   ├── sec_api/exchange=nasdaq/ingest_date=2024-06-12/companies.json
│   ├── alpha_vantage/markets/ingest_date=2024-06-12/markets.json
│   ├── alpha_vantage/news/date=2024-06-11/part-000.parquet
│   └── polygon/ohlc/date=2024-06-11/part-000.parquet
├── curated/
│   ├── companies/ingest_date=2024-06-12/part.parquet
│   ├── news/date=2024-06-11/part.parquet
│   └── ohlc/date=2024-06-11/part.parquet
└── _manifests/<pipeline>/<run_date>.json   # row counts, checksums, status
```

Quy tắc ghi: ghi `.tmp` → `os.replace`/HDFS rename; chỉ đánh dấu `_SUCCESS` sau khi validate. `StorageBackend` interface:

```python
class StorageBackend(Protocol):
    def write_bytes(self, path: str, data: bytes) -> None: ...
    def write_parquet(self, path: str, table: pa.Table) -> None: ...
    def list(self, prefix: str) -> list[str]: ...
    def exists(self, path: str) -> bool: ...
    def rename(self, src: str, dst: str) -> None: ...
```

- `LocalFS` mặc định cho học/dev.
- `HDFS` adapter dùng `pyarrow.fs.HadoopFileSystem` cho môi trường thật.
- Spark chỉ là **engine tùy chọn** (`--engine pandas|spark`); mặc định pandas/pyarrow.

### 3.5 Hợp đồng dữ liệu PostgreSQL (đã sửa)

```sql
-- sql/postgres/001_schema.sql
CREATE TABLE regions (
    region_id                SERIAL PRIMARY KEY,
    region_name              VARCHAR(50) UNIQUE NOT NULL,
    region_local_open        TIME NOT NULL,
    region_local_close       TIME NOT NULL,
    region_update_time_stamp TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE industries (
    industry_id                 SERIAL PRIMARY KEY,
    industry_name               VARCHAR(255) NOT NULL,
    industry_sector             VARCHAR(255) NOT NULL,
    industry_update_time_stamp  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT unique_industry UNIQUE (industry_name, industry_sector)
);

CREATE TABLE sicindustries (
    sic_id                      VARCHAR(10) PRIMARY KEY,  -- giữ leading zero
    sic_industry                VARCHAR(255) NOT NULL,
    sic_sector                  VARCHAR(255) NOT NULL,
    sicindustry_update_time_stamp TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE exchanges (
    exchange_id                SERIAL PRIMARY KEY,
    exchange_region_id         INT NOT NULL REFERENCES regions(region_id),
    exchange_name              VARCHAR(100) UNIQUE NOT NULL,
    exchange_update_time_stamp TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE companies (
    company_id                SERIAL PRIMARY KEY,
    company_exchange_id       INT NOT NULL REFERENCES exchanges(exchange_id),
    company_industry_id       INT REFERENCES industries(industry_id),
    company_sic_id            VARCHAR(10) REFERENCES sicindustries(sic_id),
    company_name              VARCHAR(255) NOT NULL,
    company_ticket            VARCHAR(20) NOT NULL,
    company_is_delisted       BOOLEAN NOT NULL,
    company_category          VARCHAR(255),
    company_currency          VARCHAR(10),
    company_location          VARCHAR(255),
    company_update_time_stamp TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT unique_company_delisted UNIQUE (company_ticket, company_is_delisted)
);
```

Upsert mẫu (theo thứ tự FK: regions → industries → sicindustries → exchanges → companies):

```sql
INSERT INTO regions (region_name, region_local_open, region_local_close)
VALUES %s
ON CONFLICT (region_name) DO UPDATE
SET region_local_open = EXCLUDED.region_local_open,
    region_local_close = EXCLUDED.region_local_close,
    region_update_time_stamp = now();
```

### 3.6 Hợp đồng Parquet

| Dataset | Cột bắt buộc | Kiểu | Partition |
|---|---|---|---|
| companies | company_name, company_ticket, company_is_delisted, company_category, company_currency, company_location, company_exchange_name, company_region_name, company_industry_name, company_industry_sector, company_sic_industry, company_sic_sector | string/bool | `ingest_date` |
| ohlc | company_ticket, volume, volume_weighted, open, close, high, low, time_stamp (epoch ms), num_of_trades, is_otc | string/int64/float64/bool | `date` |
| news | title, url, time_published (timestamp), authors (list<string>), summary, source, overall_sentiment_score, overall_sentiment_label, topics (list<struct>), ticker_sentiment (list<struct>) | mixed | `date` |

Ghi bằng `pyarrow.Table.from_pandas(..., preserve_index=False)` với schema tường minh; kiểm tra dtype trước khi ghi.

### 3.7 Hợp đồng DuckDB (đã sửa)

```sql
-- sql/duckdb/001_ddl.sql
CREATE SEQUENCE IF NOT EXISTS time_id_seq;
CREATE SEQUENCE IF NOT EXISTS company_id_seq;
CREATE SEQUENCE IF NOT EXISTS topic_id_seq;
CREATE SEQUENCE IF NOT EXISTS new_id_seq;
CREATE SEQUENCE IF NOT EXISTS candle_id_seq;
CREATE SEQUENCE IF NOT EXISTS new_company_id_seq;
CREATE SEQUENCE IF NOT EXISTS new_topic_id_seq;

CREATE TABLE dim_time (
    time_id      INTEGER DEFAULT nextval('time_id_seq') PRIMARY KEY,
    date         DATE NOT NULL UNIQUE,
    day_of_week  VARCHAR(10),
    month        VARCHAR(10),
    quarter      INTEGER,
    year         INTEGER,
    ingested_at  TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE dim_companies (
    company_id            INTEGER DEFAULT nextval('company_id_seq') PRIMARY KEY,
    company_ticket        VARCHAR(20) NOT NULL UNIQUE,   -- 1 dòng hiện hành / mã
    company_name          VARCHAR(255),
    company_time_stamp    TIMESTAMPTZ DEFAULT now(),
    company_is_delisted   BOOLEAN NOT NULL,
    company_category      VARCHAR(255),
    company_currency      VARCHAR(10) NOT NULL,
    company_location      VARCHAR(255),
    company_exchange_name VARCHAR(100) NOT NULL,
    company_region_name   VARCHAR(50) NOT NULL,
    company_industry_name VARCHAR(255),
    company_industry_sector VARCHAR(255),
    company_sic_industry  VARCHAR(255),
    company_sic_sector    VARCHAR(255),
    ingested_at           TIMESTAMPTZ DEFAULT now(),
    source                VARCHAR(50),
    run_id                VARCHAR(50)
);

CREATE TABLE dim_topics (
    topic_id    INTEGER DEFAULT nextval('topic_id_seq') PRIMARY KEY,
    topic_name  VARCHAR(255) NOT NULL UNIQUE,
    ingested_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE dim_news (
    new_id                       INTEGER DEFAULT nextval('new_id_seq') PRIMARY KEY,
    new_title                    TEXT NOT NULL,
    new_url                      TEXT NOT NULL UNIQUE,        -- natural key
    new_time_published           TIMESTAMPTZ,
    new_authors                  TEXT,
    new_summary                  TEXT,
    new_source                   TEXT,
    new_overall_sentiment_score  DOUBLE,
    new_overall_sentiment_label  VARCHAR(255),
    news_time_id                 INTEGER REFERENCES dim_time(time_id),
    ingested_at                  TIMESTAMPTZ DEFAULT now(),
    source                       VARCHAR(50),
    run_id                       VARCHAR(50)
);

CREATE TABLE fact_candles (
    candle_id              BIGINT DEFAULT nextval('candle_id_seq') PRIMARY KEY,
    candle_company_id      INTEGER NOT NULL REFERENCES dim_companies(company_id),
    candle_trade_date      DATE NOT NULL,
    candle_epoch_ms        BIGINT NOT NULL,
    candle_time_stamp      TIMESTAMPTZ,
    candle_volume          BIGINT NOT NULL,
    candle_volume_weighted DOUBLE NOT NULL,
    candle_open            DOUBLE NOT NULL,
    candle_close           DOUBLE NOT NULL,
    candle_high            DOUBLE NOT NULL,
    candle_low             DOUBLE NOT NULL,
    candle_num_of_trades   BIGINT NOT NULL,
    candle_is_otc          BOOLEAN DEFAULT false,
    candles_time_id        INTEGER REFERENCES dim_time(time_id),
    ingested_at            TIMESTAMPTZ DEFAULT now(),
    run_id                 VARCHAR(50),
    CONSTRAINT unique_candle UNIQUE (candle_company_id, candle_trade_date)
);

CREATE TABLE fact_news_companies (
    new_company_id                  INTEGER DEFAULT nextval('new_company_id_seq') PRIMARY KEY,
    new_company_company_id          INTEGER NOT NULL REFERENCES dim_companies(company_id),
    new_company_new_id              INTEGER NOT NULL REFERENCES dim_news(new_id),
    new_company_relevance_score     DOUBLE,
    new_company_ticker_sentiment_score DOUBLE,
    new_company_ticker_sentiment_label VARCHAR(100),
    ingested_at                     TIMESTAMPTZ DEFAULT now(),
    run_id                          VARCHAR(50),
    CONSTRAINT unique_news_company UNIQUE (new_company_new_id, new_company_company_id)
);

CREATE TABLE fact_news_topics (
    new_topic_id             INTEGER DEFAULT nextval('new_topic_id_seq') PRIMARY KEY,
    new_topic_new_id         INTEGER NOT NULL REFERENCES dim_news(new_id),
    new_topic_topic_id       INTEGER NOT NULL REFERENCES dim_topics(topic_id),
    new_topic_relevance_score DOUBLE,
    ingested_at              TIMESTAMPTZ DEFAULT now(),
    run_id                   VARCHAR(50),
    CONSTRAINT unique_news_topic UNIQUE (new_topic_new_id, new_topic_topic_id)
);
```

> `dim_companies` chọn **SCD1** (1 dòng/mã, upsert) cho v1 để giữ tương thích API và tránh phức tạp join fact. Nếu cần lịch sử, thêm `dim_companies_history` ở M9 (tùy chọn), không đổi fact.

### 3.8 Chiến lược idempotency & incremental

| Tầng | Khóa tự nhiên | Cơ chế |
|---|---|---|
| Postgres regions | `region_name` | `ON CONFLICT DO UPDATE` |
| Postgres industries | `(industry_name, industry_sector)` | `ON CONFLICT DO UPDATE` |
| Postgres sicindustries | `sic_id` | `ON CONFLICT DO UPDATE` |
| Postgres exchanges | `exchange_name` | `ON CONFLICT DO UPDATE` |
| Postgres companies | `(company_ticket, company_is_delisted)` | `ON CONFLICT DO UPDATE` |
| DuckDB dim_time | `date` | `INSERT ... ON CONFLICT DO NOTHING` |
| DuckDB dim_companies | `company_ticket` | staging + `DELETE`/`INSERT` trong transaction |
| DuckDB dim_topics | `topic_name` | `ON CONFLICT DO NOTHING` |
| DuckDB dim_news | `new_url` | `ON CONFLICT DO NOTHING` (hoặc update) |
| DuckDB fact_candles | `(company_id, trade_date)` | `DELETE` theo khóa rồi `INSERT` |
| DuckDB fact_news_* | `(new_id, topic_id/company_id)` | `DELETE` theo `new_id` rồi `INSERT` |

Nguyên tắc: mỗi pipeline mở transaction; nếu bất kỳ bước validate/insert fail → rollback toàn bộ ngày đó, ghi manifest `failed`, không để dữ liệu dở dang.

### 3.9 Orchestration

- **ETL DAG** `etl_to_database`: `crawl_companies`, `crawl_markets` → `transform_reference` → `load_reference` → `transform_exchanges` → `load_exchanges` → `transform_companies` → `load_companies`.
- **ELT DAG** `elt_to_warehouse`: `crawl_news`, `crawl_ohlc` → `write_raw_parquet` → `sync_lake` → `load_dim_companies` → `load_fact_candles` → `load_dim_news` → `load_news_facts` → `quality_checks`.
- Liên kết: `ExternalTaskSensor` chờ `etl_to_database` cùng `logical_date` (hoặc parent DAG `stock_pipeline_daily` dùng `TriggerDagRunOperator`). Khuyến nghị **parent DAG** để dễ backfill đồng bộ.
- Backfill: dùng `data_interval_start`/`params.run_date`; `airflow dags backfill`.
- Không import module có side-effect; mọi callable là hàm thuần.

### 3.10 API contract

Giữ 7 endpoint cũ + bổ sung:

| Endpoint | Query params | Trả về |
|---|---|---|
| `GET /health` | – | `{status, duckdb, version}` |
| `GET /dim_time` | `limit`, `offset` | list[dict] |
| `GET /dim_companies` | `limit`, `offset`, `ticket?` | list[dict] giữ key cũ |
| `GET /dim_topics` | `limit`, `offset` | list[dict] |
| `GET /dim_news` | `limit`, `offset`, `source?` | list[dict] giữ key cũ |
| `GET /fact_news_companies` | `limit`, `offset`, `new_id?` | list[dict] |
| `GET /fact_news_topics` | `limit`, `offset`, `new_id?` | list[dict] |
| `GET /fact_candles` | `candles_time_id` (bắt buộc), `ticker?`, `limit`, `offset` | list[dict] |

- Query tham số hoá (`?`), không nối chuỗi.
- `limit` mặc định 500, tối đa 1000; `offset >= 0`; sai → 400.
- Lỗi chuẩn `{ "error": "...", "message": "..." }`; không lộ stack trace.
- DuckDB mở `read_only=True` mỗi request hoặc pool nhỏ.
- Auth tùy chọn qua `X-API-Key` khi `API_KEY` được set.

---

## 4. ÁNH XẠ FILE CŨ → MODULE MỚI

| File cũ | Module mới | Ghi chú |
|---|---|---|
| `backend/scripts/extract/crawl_companies.py` | `src/stock_pipeline/extract/sec_api.py` | bỏ hardcode token/path |
| `backend/scripts/extract/crawl_markets.py` | `extract/alpha_vantage.py` | thêm validate |
| `elt/scripts/extract/crawl_news.py` | `extract/alpha_vantage_news.py` | sửa logic khung giờ, pagination |
| `elt/scripts/extract/crawl_ohlcs.py` | `extract/polygon.py` | thêm retry |
| `transform_to_database_1.py` | `transform/reference.py` | regions/industries/sicindustries |
| `transform_to_database_2.py` | `transform/exchanges.py` | bỏ phụ thuộc DB ngầm |
| `transform_to_database_3.py` | `transform/companies.py` | giữ lọc NYSE/NASDAQ/USD |
| `load_json_to_db_1/2/3.py` | `load/postgres.py` + `pipeline/etl_to_database.py` | gộp 1 loader, `execute_values` |
| `load_api_to_parquet.py` | `load/lake.py` + `transform/{news,ohlc}.py` | bỏ side-effect |
| `load_db_to_parquet.py` + `extract_db_to_parquet.sql` | `pipeline/elt_to_warehouse.py` + `sql/extract/companies_snapshot.sql` | tham số ngày |
| `load_parquet_to_hdfs.sh` | `load/lake.py` (HDFS adapter) + `scripts/sync_lake.py` | upload đủ 3 nhánh |
| `transform_to_datawarehouse_1.py` | `load/warehouse.py` (`upsert_dim_companies`) | hết trùng |
| `transform_to_datawarehouse_2.py` | `load/warehouse.py` (`load_candles`) + `transform/ohlc.py` | sửa type/empty check |
| `transform_to_datawarehouse_3.py` | `load/warehouse.py` (`load_news`) + `transform/news.py` | join theo url |
| `SQL/config_db/Datasource.sql` | `sql/postgres/001_schema.sql` + `002_indexes.sql` | sửa sic type/tên cột |
| `SQL/config_dw/Datawarehouse.sql` | `sql/duckdb/001_ddl.sql` + `002_indexes.sql` | sửa trailing comma |
| `SQL/config_dw/config_dw.py` | `scripts/init_db.py --reset` | không xoá mặc định |
| `SQL/config_dw/droptable.py`, `select.py` | bỏ / gộp vào script kiểm tra | mã thừa |
| `api_to_dw.py` | `api/app.py`, `api/routes/*`, `api/repositories/duckdb_repo.py` | tách trách nhiệm |
| `schedule/etl_to_db.py` | `orchestration/dags/etl_to_database.py` | sửa import |
| `schedule/elt_to_dw.py` | `orchestration/dags/elt_to_warehouse.py` | sensor/parent DAG |
| `notebook/analyse.ipynb` | `notebooks/analyse.ipynb` | dùng config path |
| `README.md` | `README.md` + `docs/` | tài liệu kỹ thuật thật |

---

## 5. LỘ TRÌNH THỰC HIỆN (M0 → M9)

Ước lượng cho 1 người, ~6–8 tuần bán thời gian (hoặc 3–4 tuần toàn thời gian).

### M0 — An toàn & đóng băng legacy (0.5–1 ngày)

| Task | Mô tả | Output | Ước lượng |
|---|---|---|---|
| M0-01 | Rotate/thu hồi toàn bộ API key & mật khẩu đã lộ; ghi checklist | Báo cáo rotate | 0.25d |
| M0-02 | Tạo `legacy/` (hoặc tag) chứa `etl-app/` gốc, đánh dấu read-only | `legacy/README.md` | 0.25d |
| M0-03 | `.gitignore` loại `__pycache__`, `*.pyc`, `*.duckdb`, `data/`, `.env` | `.gitignore` | 0.25d |
| M0-04 | Backup `datawarehouse.duckdb` + `datasource` dump (nếu có) | `backups/` | 0.25d |

**Exit:** không còn secret hoạt động; legacy bất biến; có backup.

### M1 — Khung nền tảng (2–3 ngày)

| Task | Mô tả | Phụ thuộc | Output |
|---|---|---|---|
| M1-01 | `pyproject.toml` (ruff, black, mypy, pytest, pydantic-settings, psycopg[binary], duckdb, pyarrow, pandas, flask, requests, tenacity) | – | file + lock |
| M1-02 | `config/settings.py` + `config/pipeline.yaml` + `.env.example` | M1-01 | config |
| M1-03 | `common/logging.py` (JSON log, che secret) | M1-02 | module |
| M1-04 | `common/http.py` (timeout, retry/backoff, 429, validate JSON) | M1-01 | module |
| M1-05 | `common/db.py`, `common/io.py`, `common/dates.py` | M1-02 | module |
| M1-06 | `Makefile`, README khung, pre-commit | M1-01 | DX |
| M1-07 | Unit test settings/http | M1-02..04 | tests |

**Acceptance:** `make setup && make test` xanh; thiếu env bắt buộc → lỗi rõ; log không in secret; `grep -R "/home/anhcu"` = 0.

### M2 — ETL PostgreSQL (5–7 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M2-01 | `sql/postgres/001_schema.sql` + `002_indexes.sql` (đã sửa sic type, tên cột) | M1 |
| M2-02 | `extract/sec_api.py`, `extract/alpha_vantage.py` (lưu raw JSON atomic) | M1 |
| M2-03 | `transform/reference.py`, `exchanges.py`, `companies.py` (idempotent, giữ nullable hợp lệ) | M2-02 |
| M2-04 | `load/postgres.py` (upsert, `execute_values`, thứ tự FK) | M2-01, M2-03 |
| M2-05 | `pipeline/etl_to_database.py` (hàm `run(run_date)`) | M2-04 |
| M2-06 | Fixtures từ data mẫu (companies/markets) + unit tests transform | M2-03 |
| M2-07 | Integration test: chạy 2 lần, count không đổi; FK hợp lệ | M2-05 |

**Acceptance:** ETL chạy 2 lần không đổi số dòng; 28.206 companies + 16 markets/ngày nạp đúng; lỗi API retry; lỗi vĩnh viễn fail rõ, rollback.

### M3 — Data Lake & crawlers (4–6 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M3-01 | `extract/alpha_vantage_news.py` (phân trang theo time range, dedupe url) | M1 |
| M3-02 | `extract/polygon.py` (OHLC theo ngày, retry) | M1 |
| M3-03 | `transform/news.py`, `transform/ohlc.py` (schema tường minh) | M3-01/02 |
| M3-04 | `load/lake.py` (LocalFS + HDFS adapter, atomic write, manifest) | M1 |
| M3-05 | `pipeline/elt_to_warehouse.py` bước raw → curated + `sync_lake` | M3-03/04 |
| M3-06 | Contract test Parquet schema; test atomic write | M3-03/04 |

**Acceptance:** 992 tin/ngày + OHLC nạp đủ; không trùng url; file tạm không xuất hiện trong lake; chuyển `LAKE_BACKEND=hdfs` không đổi code pipeline.

### M4 — DuckDB Warehouse (5–7 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M4-01 | `sql/duckdb/001_ddl.sql` (sửa trailing comma, type, unique) | M1 |
| M4-02 | `scripts/init_db.py` (`--reset` tường minh) | M4-01 |
| M4-03 | `load/warehouse.py`: `upsert_dim_companies`, `load_candles`, `load_news` (join theo url) | M4-01 |
| M4-04 | Xử lý `dim_time` (date unique, quarter int) | M4-03 |
| M4-05 | Data quality checks (not null, unique, FK, rowcount parity) | M4-03 |
| M4-06 | Integration test: chạy 2 lần cùng ngày, count không đổi; fact join đúng với 2 tin trùng title | M4-03..05 |

**Acceptance:** 7 bảng tạo thành công; `dim_companies` không trùng ticket; `fact_candles` unique (company, date); `fact_news_*` unique (new_id, topic/company); rowcount DuckDB = rowcount Parquet.

### M5 — API (3–4 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M5-01 | `api/app.py` (factory), `routes/*`, `repositories/duckdb_repo.py` | M4 |
| M5-02 | 7 endpoint cũ + `/health` + pagination + filter | M5-01 |
| M5-03 | Error handler chuẩn; API key tùy chọn; bind `API_HOST` | M5-01 |
| M5-04 | Contract tests (status, JSON key, 4xx) | M5-02 |
| M5-05 | Security check: parameterized, no secret leak | M5-02 |

**Acceptance:** JSON key khớp bản gốc; `limit`/`offset` hoạt động; thiếu `candles_time_id` → 400; không 500 với input xấu.

### M6 — Orchestration & backfill (3–4 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M6-01 | `dags/etl_to_database.py` (không side-effect, cron từ config) | M2 |
| M6-02 | `dags/elt_to_warehouse.py` + sensor/parent DAG | M3, M4 |
| M6-03 | `scripts/backfill.py` + `params.run_date` | M2, M3 |
| M6-04 | DAG integrity test (`DagBag` import) | M6-01/02 |
| M6-05 | Docker Compose (postgres + api; airflow profile) | M1..M5 |

**Acceptance:** `DagBag` import sạch, không gọi API; backfill 11/06–01/07 tái lập đủ; ETL→ELT đúng thứ tự.

### M7 — Chất lượng, test, CI (4–5 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M7-01 | Bổ sung unit/integration/contract/e2e đạt coverage ≥ 70% phần lõi | M2..M6 |
| M7-02 | `common/quality.py`: uniqueness, not-null, FK, freshness, rowcount | M4 |
| M7-03 | GitHub Actions: lint, format, type, test, secret scan | M1 |
| M7-04 | Pre-commit + Dependabot | M1 |
| M7-05 | E2E fixtures → Postgres → Parquet → DuckDB → API | M6 |

**Acceptance:** CI xanh trên PR; `make test` một lệnh; e2e pass; quality report ghi manifest.

### M8 — Tài liệu & đóng gói (3–4 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M8-01 | README kỹ thuật: kiến trúc, setup, chạy, backfill, troubleshooting | M7 |
| M8-02 | `docs/data_dictionary.md`, `docs/runbook.md`, sơ đồ luồng | M7 |
| M8-03 | Cập nhật notebook dùng config; thêm biểu đồ phân tích | M5 |
| M8-04 | Dockerfile API + compose hoàn chỉnh; kiểm tra máy sạch | M6 |

**Acceptance:** người mới dựng lại từ README < 15 phút; data dictionary đủ 12 bảng.

### M9 — Cutover, parity, decommission (3–5 ngày)

| Task | Mô tả | Phụ thuộc |
|---|---|---|
| M9-01 | `scripts/parity_check.py`: so sánh count/key/giá trị với legacy trên cùng data mẫu | M8 |
| M9-02 | Chạy song song legacy vs mới 1–2 chu kỳ; đối chiếu API response | M9-01 |
| M9-03 | Backfill lịch sử 11/06–01/07/2024 vào môi trường mới | M6 |
| M9-04 | Chuyển Power BI sang API mới; xác nhận 7 endpoint | M9-02 |
| M9-05 | Tắt DAG legacy, archive, ghi changelog; (tùy chọn) SCD2 history | M9-04 |

**Acceptance:** parity report không còn mục thiếu không lý do; API mới phục vụ Power BI; legacy tắt an toàn; rollback có hướng dẫn.

---

## 6. KẾ HOẠCH KIỂM THỬ CHI TIẾT

### 6.1 Kim tự tháp test

| Tầng | Số lượng mục tiêu | Nội dung |
|---|---|---|
| Unit | ~35 test | transform từng nguồn, date parse, sic leading zero, null/empty, http retry, settings |
| Integration | ~12 test | Postgres upsert 2 lần, FK, DuckDB upsert 2 lần, fact join URL, lake atomic |
| Contract | ~10 test | Parquet schema, API JSON key/type, DAG deps |
| E2E | 2–3 test | fixtures → full pipeline → API query |
| Data quality | bộ rule | not-null, unique, FK, freshness, rowcount reconciliation |

### 6.2 Fixtures

- Trích subset nhỏ từ dữ liệu thật: 50 companies, 5 markets, 3 news (có 2 tin trùng title khác url), 20 OHLC.
- Lưu tại `tests/fixtures/`; không commit toàn bộ 270 MB.
- Mock HTTP bằng `responses`/`respx`; không gọi API thật trong test.

### 6.3 Các ca kiểm thử bắt buộc

| ID | Ca | Kỳ vọng |
|---|---|---|
| T-01 | ETL chạy 2 lần | count regions/industries/sic/exchanges/companies không đổi |
| T-02 | sic `"0100"` | lưu `"0100"`, không thành `100` |
| T-03 | company thiếu industry | vẫn nạp, `company_industry_id` NULL |
| T-04 | API markets thiếu key `markets` | lỗi rõ, retry theo cấu hình, không ghi file dở |
| T-05 | ELT chạy 2 lần cùng ngày | count dim/fact không đổi |
| T-06 | 2 news trùng title khác url | 2 `dim_news`, fact map đúng `new_id` theo url |
| T-07 | volume > 2^31 | lưu đúng BIGINT |
| T-08 | Parquet schema sai dtype | contract test fail trước khi load |
| T-09 | `/fact_candles` thiếu param | 400, không 500 |
| T-10 | `/fact_candles?candles_time_id=abc` | 400 |
| T-11 | DAG import | không gọi API/DB, `DagBag` sạch |
| T-12 | Backfill 2 ngày | đủ dữ liệu cả 2 ngày, không mất ngày fail |
| T-13 | Secret scan | không phát hiện token |
| T-14 | API input chứa SQL | không lỗi, parameterized |
| T-15 | E2E fixtures | API trả đúng số dòng |

### 6.4 Tiêu chí chất lượng dữ liệu

- `dim_companies.company_ticket` unique, not null.
- `dim_news.new_url` unique, not null; `new_time_published` parse được.
- `fact_candles` unique `(company_id, trade_date)`; volume ≥ 0; OHLC > 0.
- `fact_news_*` FK tồn tại; relevance score ∈ [0,1] (nếu API đảm bảo).
- Rowcount curated vs warehouse chênh 0 (sau dedupe theo khóa).
- Freshness: ngày mới nhất trong `dim_time` = run_date - 1 (theo lịch giao dịch).

---

## 7. CI/CD & VẬN HÀNH

### 7.1 CI (GitHub Actions)

```yaml
jobs:
  quality:
    - ruff check .
    - black --check .
    - mypy src
    - pytest -q --cov=src --cov-fail-under=70
    - gitleaks detect
  integration:
    services: postgres:16
    - pytest tests/integration
```

### 7.2 Docker Compose

- `postgres:16` (volume, healthcheck).
- `api` (build từ Dockerfile, phụ thuộc postgres + duckdb volume).
- profile `airflow`: airflow standalone (dev) hoặc dùng Airflow ngoài.
- profile `hdfs`/`spark` **không bắt buộc**; chỉ bật khi học.

### 7.3 Runbook

- Khởi tạo: `make setup`, `make up`, `make schema`.
- Chạy ngày: `make etl DATE=2024-06-12`, `make elt DATE=2024-06-12`.
- Backfill: `make backfill START=2024-06-11 END=2024-07-01`.
- Kiểm tra: `make quality`, `make parity`.
- Lỗi thường gặp: thiếu env, API 429, DuckDB lock, FK order, timezone.

### 7.4 Observability

- Log JSON có `run_id`, `pipeline`, `stage`, `rows_in/out`, `duration_ms`.
- Manifest `_manifests/<pipeline>/<run_date>.json` ghi trạng thái + checksum.
- Cảnh báo Airflow email/Slack khi fail (giữ như bản gốc).

---

## 8. KẾ HOẠCH MIGRATION & CUTOVER

1. **Freeze**: legacy chỉ đọc; backup DB/DW.
2. **Build song song**: pipeline mới chạy trên fixtures trước, rồi data thật.
3. **Parity**: `parity_check.py` so sánh:
   - Postgres: count + tập `company_ticket` + giá trị mẫu theo bảng.
   - DuckDB: count 7 bảng + kiểm tra `dim_companies` distinct ticket + fact sample.
   - API: response 7 endpoint trên cùng tham số.
4. **Backfill** lịch sử 21 ngày mẫu.
5. **Switch**: đổi Power BI sang API mới; theo dõi 1–2 chu kỳ.
6. **Decommission**: tắt DAG cũ, archive `etl-app/`, ghi CHANGELOG.
7. **Rollback**: giữ legacy + backup; nếu parity fail, bật lại DAG cũ.

---

## 9. RỦI RO & GIẢM THIỂU

| Rủi ro | Mức | Giảm thiểu |
|---|---|---|
| API key hết hạn/quota (Alpha Vantage/Polygon) | Cao | Fixtures + cache raw; tách extract khỏi transform; dùng free tier có giới hạn |
| Gộp `_1/_2/_3` làm mất khác biệt nghiệp vụ | Cao | Diff từng file, bảng ánh xạ, test parity với bản gốc |
| DuckDB không hỗ trợ `ON CONFLICT` cho mọi trường hợp | Trung bình | Dùng staging + `DELETE`/`INSERT` trong transaction; test version cụ thể |
| HDFS/Spark quá tải cho mục đích học | Thấp | LocalFS mặc định; adapter tùy chọn; Spark optional |
| Timezone/kiểu dữ liệu lệch | Trung bình | Chuẩn hoá UTC trong config; contract test dtype; parse epoch ms |
| Dữ liệu mẫu 270 MB không commit | Trung bình | Subset fixtures; DVC hoặc hướng dẫn tải; `.gitignore` |
| Power BI phụ thuộc JSON key cũ | Trung bình | Giữ key/endpoint; contract test; giai đoạn song song |
| Schema change (`sic_id` type, cột rename) | Trung bình | Migration script + parity; ghi rõ breaking change |
| Airflow version khác nhau | Trung bình | Pin constraint file; test DAG import trong CI |
| Chạy lại gây trùng do logic cũ | Cao | Idempotency test bắt buộc ở M2/M4 |

---

## 10. QUYẾT ĐỊNH ĐÃ CHỐT & CÂU HỎI CÒN LẠI

### 10.1 Đã chốt (theo xác nhận của người dùng)

| # | Quyết định | Giá trị đã chốt | Ảnh hưởng |
|---|---|---|---|
| D1 | Data Lake | **Local Parquet mặc định + adapter HDFS** | M3-04 dùng `StorageBackend`; Spark chỉ optional |
| D3 | Lịch sử `dim_companies` | **SCD1 – 1 dòng/mã, upsert** | M4-03 upsert theo `company_ticket`; không point-in-time join |
| D4 | Vị trí mã mới | **`stock-pipeline/` mới, `etl-app/` → legacy** | M0-02 đóng băng legacy; không sửa bản gốc |
| D9 | Phạm vi | **Full M0–M9** | Làm đủ test, CI, Docker, cutover, parity |

### 10.2 Còn lại (dùng mặc định trong kế hoạch, đổi được)

| # | Câu hỏi | Mặc định đang áp dụng |
|---|---|---|
| D2 | Giữ tương thích 100% JSON key cho Power BI? | Có, giữ 7 endpoint + key cốt lõi |
| D5 | Có cần auth API không? | Tùy chọn qua `API_KEY`; mặc định tắt ở dev |
| D6 | Version stack? | Python 3.11, Postgres 16, DuckDB 1.x, Airflow 2.9+ |
| D7 | Giữ cột `company_cik/cusip/fama*`? | Không ở v1 (parity); thêm optional sau |
| D8 | Dashboard/BI mới? | Không trong scope; chỉ giữ API cho Power BI |

---

## 11. DEFINITION OF DONE & SUCCESS METRICS

### 11.1 DoD cho từng phase

- [ ] Code + test + tài liệu của phase đã merge.
- [ ] Acceptance criteria của phase pass trên CI.
- [ ] Không thêm secret/path tuyệt đối.
- [ ] Manifest/log ghi đủ `run_id`, row counts.
- [ ] Cập nhật bảng ánh xạ/defect register (đánh dấu đã sửa).

### 11.2 Success metrics toàn dự án

| Chỉ số | Ngưỡng |
|---|---|
| Thời gian setup máy sạch | < 15 phút |
| Test coverage phần lõi | ≥ 70% |
| Số secret/path tuyệt đối trong mã | 0 |
| Idempotency (chạy 2 lần) | 0 bản ghi trùng |
| E2E fixtures | pass 100% |
| Parity với legacy (count/key) | 100% mục kiểm kê |
| API contract | 7/7 endpoint tương thích |
| Backfill 21 ngày | đủ, không lỗi |

---

## 12. PHỤ LỤC

### 12.1 Lệnh vận hành dự kiến

```bash
make setup                 # tạo venv + cài deps
make up                    # docker compose up -d postgres
make schema                # tạo Postgres + DuckDB schema
make etl DATE=2024-06-12   # chạy ETL cho ngày
make elt DATE=2024-06-12   # chạy ELT cho ngày
make backfill START=2024-06-11 END=2024-07-01
make api                   # chạy Flask
make test                  # unit + integration + contract
make quality               # data quality checks
make parity                # so sánh legacy vs mới
```

### 12.2 Checklist bàn giao

- [ ] Repo `stock-pipeline/` sạch, không data lớn.
- [ ] `.env.example` đầy đủ, README hướng dẫn.
- [ ] DDL Postgres + DuckDB chạy được.
- [ ] 2 DAG import sạch, backfill được.
- [ ] 7 endpoint API + `/health`.
- [ ] Bộ test + CI xanh.
- [ ] Báo cáo parity + biên bản rotate secret.
- [ ] Legacy archive + hướng dẫn rollback.

### 12.3 Thứ tự ưu tiên sửa lỗi (nếu chỉ có 1 tuần)

1. BUG-01 (secret) + BUG-02 (path) — bảo mật & chạy được.
2. BUG-03 (side-effect) + BUG-04 (DDL) + BUG-05 (HDFS companies) — pipeline chạy.
3. BUG-06 (dedupe) + BUG-07 (join url) + BUG-08 (backfill) — đúng dữ liệu.
4. BUG-13 (DAG race) + BUG-24 (`config_dw` xoá DB) — vận hành an toàn.
5. BUG-19 (API) + BUG-25/26 (CI/repo) — bàn giao.

---

**Hết kế hoạch.**
