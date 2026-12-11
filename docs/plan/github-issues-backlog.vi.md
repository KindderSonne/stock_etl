# Backlog GitHub Issues — Tái tạo, nâng cấp & sửa lỗi Stock ETL/ELT

> **Nguồn dữ liệu chuẩn:** `github-issues-backlog.json`  
> **Kế hoạch gốc:** `rebuild-upgrade-fix-plan.vi.md`  
> **Công cụ import:** `github-issues-import.py` (gh CLI)

## 1. Tổng quan

- **Tổng issue:** 97
- **Epic:** 10 • **Task:** 45 • **Bug:** 28 • **Test:** 10 • **Docs:** 4
- **Milestone:** 10 (M0–M9)
- **Label:** 38
- **Ước lượng thô:** ~96.8 người-ngày cho task/bug/test/docs (epic là rollup, không cộng dồn; chưa gồm review/buffer)
- **Nguyên tắc:** mỗi issue độc lập, có tiêu chí chấp nhận kiểm thử được, idempotent khi import.

## 2. Label taxonomy

| Label | Màu | Ý nghĩa |
|---|---|---|
| `type:epic` | #6f42c1 | Epic / nhóm công việc lớn |
| `type:task` | #1d76db | Công việc triển khai |
| `type:bug` | #d73a4a | Lỗi cần sửa |
| `type:test` | #0e8a16 | Kiểm thử |
| `type:docs` | #5319e7 | Tài liệu |
| `type:infra` | #fbca04 | Hạ tầng / CI / Docker |
| `area:foundation` | #c5def5 | Khung dự án, config, common |
| `area:security` | #b60205 | Bảo mật, secret, quyền |
| `area:extract` | #bfd4f2 | Tầng extract / crawler |
| `area:transform` | #bfdadc | Tầng transform |
| `area:load` | #d4c5f9 | Tầng load |
| `area:postgres` | #336791 | PostgreSQL nguồn |
| `area:lake` | #006b75 | Data Lake / Parquet / HDFS |
| `area:warehouse` | #f9d0c4 | DuckDB warehouse |
| `area:api` | #5319e7 | Flask API |
| `area:orchestration` | #fef2c0 | Airflow DAG / backfill |
| `area:quality` | #0e8a16 | Data quality / test |
| `area:ci` | #ededed | CI/CD / pre-commit |
| `area:infra` | #d4c5f9 | Hạ tầng: Docker, compose, hạ tầng chạy |
| `area:docs` | #d4c5f9 | Tài liệu / README / runbook |
| `priority:P0` | #b60205 | Chặn tiến độ, phải làm trước |
| `priority:P1` | #d93f0b | Cao |
| `priority:P2` | #fbca04 | Trung bình |
| `priority:P3` | #0e8a16 | Thấp / tùy chọn |
| `size:S` | #c2e0c6 | <= 0.5 ngày |
| `size:M` | #bfd4f2 | 1-2 ngày |
| `size:L` | #f9d0c4 | 3-5 ngày |
| `size:XL` | #e99695 | > 5 ngày / epic |
| `phase:M0` | #ededed | An toàn & đóng băng legacy |
| `phase:M1` | #ededed | Nền tảng |
| `phase:M2` | #ededed | ETL PostgreSQL |
| `phase:M3` | #ededed | Data Lake & crawlers |
| `phase:M4` | #ededed | DuckDB Warehouse |
| `phase:M5` | #ededed | API |
| `phase:M6` | #ededed | Orchestration & backfill |
| `phase:M7` | #ededed | Chất lượng & CI |
| `phase:M8` | #ededed | Tài liệu & đóng gói |
| `phase:M9` | #ededed | Cutover, parity, decommission |

## 3. Milestones

| Milestone | Mục tiêu | Số issue | Epic |
|---|---|---:|---|
| **M0** | An toàn & đóng băng legacy | 9 | EPIC-M0 |
| **M1** | Khung nền tảng: config, logging, HTTP client, test | 10 | EPIC-M1 |
| **M2** | ETL PostgreSQL: schema, extract, transform, upsert, idempotency | 15 | EPIC-M2 |
| **M3** | Data Lake & crawlers: news, OHLC, Parquet, local/HDFS adapter | 13 | EPIC-M3 |
| **M4** | DuckDB Warehouse: DDL, dim/fact loaders, quality, idempotency | 16 | EPIC-M4 |
| **M5** | Flask API: 7 endpoint cũ, pagination, health, contract test | 7 | EPIC-M5 |
| **M6** | Orchestration: DAG, dependency, backfill, Docker Compose | 7 | EPIC-M6 |
| **M7** | Chất lượng: test coverage, quality rules, CI, e2e | 6 | EPIC-M7 |
| **M8** | Tài liệu, notebook, Dockerfile, đóng gói | 7 | EPIC-M8 |
| **M9** | Cutover, parity với legacy, backfill lịch sử, decommission | 7 | EPIC-M9 |

## 4. Danh sách Epic

| ID | Tiêu đề | Priority | Ước lượng | Milestone | Phụ thuộc |
|---|---|---|---:|---|---|
| `EPIC-M0` | Epic M0 - An toàn & đóng băng legacy | P0 | 1d | M0 | – |
| `EPIC-M1` | Epic M1 - Khung nền tảng | P0 | 3d | M1 | EPIC-M0 |
| `EPIC-M2` | Epic M2 - ETL PostgreSQL | P0 | 7d | M2 | EPIC-M1 |
| `EPIC-M3` | Epic M3 - Data Lake & crawlers | P0 | 6d | M3 | EPIC-M1 |
| `EPIC-M4` | Epic M4 - DuckDB Warehouse | P0 | 7d | M4 | EPIC-M2, EPIC-M3 |
| `EPIC-M5` | Epic M5 - Flask API | P1 | 4d | M5 | EPIC-M4 |
| `EPIC-M6` | Epic M6 - Orchestration & backfill | P1 | 4d | M6 | EPIC-M2, EPIC-M3, EPIC-M4 |
| `EPIC-M7` | Epic M7 - Chất lượng & CI | P1 | 5d | M7 | EPIC-M2, EPIC-M3, EPIC-M4, EPIC-M5, EPIC-M6 |
| `EPIC-M8` | Epic M8 - Tài liệu & đóng gói | P2 | 4d | M8 | EPIC-M7 |
| `EPIC-M9` | Epic M9 - Cutover, parity & decommission | P2 | 5d | M9 | EPIC-M8 |

## 5. Backlog theo milestone

### M0 — An toàn & đóng băng legacy

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M0` | Epic M0 - An toàn & đóng băng legacy | epic | P0 | XL | 1d | – |
| `BUG-01` | Lộ API key và mật khẩu DB trong source | bug | P0 | S | 0.25d | M0-01 |
| `BUG-02` | Hardcode đường dẫn tuyệt đối /home/anhcu trong mọi script | bug | P0 | M | 1d | M1-02 |
| `BUG-26` | Repo chứa pycache, duckdb và 270MB data | bug | P2 | S | 0.25d | M0-03 |
| `M0-01` | Rotate toàn bộ API key và mật khẩu đã lộ | task | P0 | S | 0.25d | – |
| `M0-02` | Đóng băng etl-app làm legacy | task | P0 | S | 0.25d | – |
| `M0-03` | Dọn repo: .gitignore, bỏ pycache/duckdb/data lớn | task | P1 | S | 0.25d | M0-02 |
| `M0-04` | Backup PostgreSQL và DuckDB trước khi tái tạo | task | P0 | S | 0.25d | – |
| `M0-05` | Tạo labels, milestones và Project board trên GitHub | task | P1 | S | 0.25d | – |

### M1 — Khung nền tảng: config, logging, HTTP client, test

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M1` | Epic M1 - Khung nền tảng | epic | P0 | XL | 3d | EPIC-M0 |
| `BUG-10` | Crawler không kiểm tra HTTP status/JSON key | bug | P1 | S | 0.5d | M1-04 |
| `BUG-25` | Thiếu requirements/lockfile/Docker/CI | bug | P1 | M | 1d | M1-01, M1-06 |
| `M1-01` | Tạo pyproject.toml, dependency và lockfile | task | P0 | M | 1d | M0-03 |
| `M1-02` | Config 12-factor: settings.py, pipeline.yaml, .env.example | task | P0 | M | 1.5d | M1-01 |
| `M1-03` | Logging JSON có run_id và che secret | task | P1 | S | 0.5d | M1-02 |
| `M1-04` | HTTP client dùng chung: timeout, retry, backoff, rate-limit | task | P0 | M | 1.5d | M1-02 |
| `M1-05` | Common DB, IO atomic, date utils | task | P1 | M | 1d | M1-02 |
| `M1-06` | Makefile, pre-commit và README khung | task | P2 | S | 0.5d | M1-01 |
| `M1-07` | Unit test nền tảng: settings và http | test | P1 | M | 1d | M1-02, M1-04 |

### M2 — ETL PostgreSQL: schema, extract, transform, upsert, idempotency

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M2` | Epic M2 - ETL PostgreSQL | epic | P0 | XL | 7d | EPIC-M1 |
| `BUG-03` | Module tự chạy khi import gây side-effect cho Airflow | bug | P0 | M | 1d | M2-05 |
| `BUG-08` | Chỉ xử lý file mới nhất, mất dữ liệu ngày fail | bug | P1 | M | 1d | M2-05 |
| `BUG-11` | sic_id INT làm mất leading zero và UNIQUE sai | bug | P1 | S | 0.5d | M2-01 |
| `BUG-12` | Cột timestamp trong exchanges đặt sai tên | bug | P2 | S | 0.25d | M2-01 |
| `BUG-14` | Load JSON insert từng dòng, chậm | bug | P2 | S | 0.5d | M2-04 |
| `BUG-21` | dropna() loại oan công ty thiếu industry/currency | bug | P2 | S | 0.5d | M2-03 |
| `BUG-22` | Transform exchanges phụ thuộc ngầm vào DB đã có regions | bug | P2 | S | 0.5d | M2-03 |
| `M2-01` | PostgreSQL DDL và index đã sửa lỗi | task | P0 | M | 1d | M1-02 |
| `M2-02` | Extractor SEC-API companies và Alpha Vantage markets | task | P0 | M | 2d | M1-04 |
| `M2-03` | Transform reference, exchanges, companies | task | P0 | L | 3d | M2-02 |
| `M2-04` | PostgreSQL upsert loader dùng execute_values | task | P0 | M | 1.5d | M2-01, M2-03 |
| `M2-05` | Pipeline etl_to_database(run_date) và entrypoint | task | P0 | M | 1.5d | M2-04 |
| `M2-06` | Fixtures và unit test transform ETL | test | P1 | M | 1.5d | M2-03 |
| `M2-07` | Integration test ETL idempotent và FK | test | P0 | M | 1.5d | M2-05 |

### M3 — Data Lake & crawlers: news, OHLC, Parquet, local/HDFS adapter

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M3` | Epic M3 - Data Lake & crawlers | epic | P0 | XL | 6d | EPIC-M1 |
| `BUG-05` | Pipeline companies bị đứt: HDFS upload bị comment | bug | P0 | S | 0.5d | M3-05 |
| `BUG-09` | Logic crawl_news chia khung giờ dễ mất/trùng tin | bug | P1 | M | 1d | M3-01 |
| `BUG-20` | KeyError khi API thiếu feed/markets | bug | P1 | S | 0.5d | M3-01 |
| `BUG-23` | HDFS sync chỉ upload file mới nhất bằng ls -t | bug | P2 | S | 0.5d | M3-04 |
| `BUG-28` | Query extract companies hardcode CURRENT_DATE | bug | P2 | S | 0.5d | M3-06 |
| `M3-01` | Extractor Alpha Vantage NEWS_SENTIMENT | task | P0 | M | 2d | M1-04 |
| `M3-02` | Extractor Polygon OHLC theo ngày | task | P0 | M | 1.5d | M1-04 |
| `M3-03` | Transform news và OHLC sang Parquet schema | task | P0 | L | 3d | M3-01, M3-02 |
| `M3-04` | StorageBackend LocalFS + HDFS và ghi atomic | task | P0 | M | 2d | M1-05 |
| `M3-05` | Pipeline ELT raw → curated và sync lake | task | P0 | L | 3d | M3-03, M3-04 |
| `M3-06` | Extract companies snapshot có tham số ngày | task | P1 | M | 1.5d | M2-01 |
| `M3-07` | Contract test schema Parquet | test | P1 | M | 1d | M3-03 |

### M4 — DuckDB Warehouse: DDL, dim/fact loaders, quality, idempotency

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M4` | Epic M4 - DuckDB Warehouse | epic | P0 | XL | 7d | EPIC-M2, EPIC-M3 |
| `BUG-04` | Datawarehouse.sql lỗi cú pháp do dấu phẩy thừa | bug | P0 | S | 0.25d | M4-01 |
| `BUG-06` | dim_companies nhân bản mỗi lần chạy | bug | P0 | M | 1d | M4-03 |
| `BUG-07` | Fact news join theo title gây sai/cartesian | bug | P0 | M | 1d | M4-05 |
| `BUG-15` | new_authors VARCHAR[] dễ lỗi qua Arrow | bug | P1 | S | 0.5d | M4-05 |
| `BUG-16` | dim_time quarter VARCHAR và thứ/tháng tiếng Anh | bug | P2 | S | 0.25d | M4-04 |
| `BUG-17` | Hàm is_parquet_file_empty đảo nghĩa | bug | P2 | S | 0.25d | M4-04 |
| `BUG-18` | fact_candles dùng INTEGER volume và CHAR(15) epoch | bug | P1 | S | 0.5d | M4-04 |
| `BUG-24` | config_dw.py xoá DuckDB mỗi lần chạy | bug | P1 | S | 0.25d | M4-02 |
| `M4-01` | DuckDB DDL và index đã sửa lỗi | task | P0 | M | 1.5d | M1-02 |
| `M4-02` | Script init_db có --reset tường minh | task | P0 | S | 0.5d | M4-01 |
| `M4-03` | Warehouse loader dim_companies SCD1 | task | P0 | M | 2d | M4-02, M3-05 |
| `M4-04` | Warehouse loader dim_time và fact_candles | task | P0 | L | 2.5d | M4-03, M3-03 |
| `M4-05` | Warehouse loader dim_news và fact_news_* | task | P0 | L | 3d | M4-03, M3-03 |
| `M4-06` | Data quality checks cho warehouse | task | P1 | M | 1.5d | M4-03, M4-04, M4-05 |
| `M4-07` | Integration test ELT idempotent | test | P0 | M | 1.5d | M4-05 |

### M5 — Flask API: 7 endpoint cũ, pagination, health, contract test

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M5` | Epic M5 - Flask API | epic | P1 | XL | 4d | EPIC-M4 |
| `BUG-19` | API thiếu pagination, health, auth; bind 0.0.0.0 | bug | P1 | M | 1d | M5-03 |
| `M5-01` | API app factory và DuckDB repository | task | P1 | M | 1.5d | M4-06 |
| `M5-02` | 7 endpoint cũ, pagination và /health | task | P1 | M | 1.5d | M5-01 |
| `M5-03` | Error handler chuẩn, auth tùy chọn, bind host config | task | P1 | S | 0.75d | M5-02 |
| `M5-04` | Contract test API endpoints | test | P1 | M | 1.5d | M5-03 |
| `M5-05` | Security review bề mặt API | task | P2 | S | 0.5d | M5-03 |

### M6 — Orchestration: DAG, dependency, backfill, Docker Compose

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M6` | Epic M6 - Orchestration & backfill | epic | P1 | XL | 4d | EPIC-M2, EPIC-M3, EPIC-M4 |
| `BUG-13` | Race giữa DAG ETL 00:01 và ELT 01:01 | bug | P1 | S | 0.5d | M6-02 |
| `M6-01` | DAG etl_to_database không side-effect | task | P1 | M | 1.5d | M2-05 |
| `M6-02` | DAG elt_to_warehouse và phụ thuộc ETL | task | P1 | M | 2d | M3-05, M4-05 |
| `M6-03` | Backfill script và tham số ngày | task | P1 | M | 1.5d | M2-05, M3-05 |
| `M6-04` | DAG integrity test | test | P1 | S | 0.75d | M6-02 |
| `M6-05` | Docker Compose đầy đủ postgres, api, airflow profile | task | P1 | M | 1.5d | M5-03 |

### M7 — Chất lượng: test coverage, quality rules, CI, e2e

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M7` | Epic M7 - Chất lượng & CI | epic | P1 | XL | 5d | EPIC-M2, EPIC-M3, EPIC-M4, EPIC-M5, EPIC-M6 |
| `M7-01` | Bổ sung test đạt coverage >= 70% phần lõi | test | P1 | L | 2d | M2-07, M4-07, M5-04 |
| `M7-02` | Quality rule engine và báo cáo manifest | task | P1 | M | 1.5d | M4-06 |
| `M7-03` | GitHub Actions: lint, format, type, test, secret scan | task | P1 | M | 1d | M1-06 |
| `M7-04` | Pre-commit và Dependabot | task | P2 | S | 0.5d | M7-03 |
| `M7-05` | E2E test fixtures xuyên pipeline | test | P1 | M | 2d | M6-05 |

### M8 — Tài liệu, notebook, Dockerfile, đóng gói

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M8` | Epic M8 - Tài liệu & đóng gói | epic | P2 | XL | 4d | EPIC-M7 |
| `BUG-27` | Notebook hardcode đường dẫn DuckDB | bug | P3 | S | 0.5d | M8-04 |
| `M8-01` | README kỹ thuật đầy đủ | docs | P2 | M | 1d | M7-05 |
| `M8-02` | Data dictionary 12 bảng | docs | P2 | M | 1d | M4-06 |
| `M8-03` | Runbook vận hành và xử lý sự cố | docs | P2 | M | 1d | M8-01 |
| `M8-04` | Cập nhật notebook dùng config, bỏ hardcode path | docs | P3 | M | 1d | M5-02 |
| `M8-05` | Dockerfile API và hướng dẫn đóng gói | task | P2 | S | 0.75d | M6-05 |

### M9 — Cutover, parity với legacy, backfill lịch sử, decommission

| ID | Tiêu đề | Type | Priority | Size | Ước lượng | Phụ thuộc |
|---|---|---|---|---|---:|---|
| `EPIC-M9` | Epic M9 - Cutover, parity & decommission | epic | P2 | XL | 5d | EPIC-M8 |
| `M9-01` | Script parity check legacy vs bản mới | task | P1 | M | 1.5d | M8-01 |
| `M9-02` | Chạy song song và đối chiếu API | test | P1 | M | 1.5d | M9-01, M5-04 |
| `M9-03` | Backfill lịch sử 11/06-01/07/2024 | task | P1 | M | 1.5d | M6-03 |
| `M9-04` | Chuyển Power BI sang API mới | task | P1 | M | 1d | M9-02 |
| `M9-05` | Tắt DAG legacy, archive và changelog | task | P2 | S | 0.5d | M9-04 |
| `M9-06` | Tùy chọn: SCD2 lịch sử dim_companies | task | P3 | L | 3d | M4-03 |

## 6. Mẫu nội dung ticket

Mỗi issue được tạo với body tự động gồm:

```markdown
## Mô tả
<description>

## Phạm vi / Việc cần làm
- [ ] Triển khai theo mô tả
- [ ] Cập nhật tài liệu/test liên quan

## Tiêu chí chấp nhận
- [ ] <acceptance 1>
- [ ] <acceptance 2>

## Epic
- EPIC-M2

## Phụ thuộc
- M2-01

## Ước lượng
- 1.5 ngày • size `M` • priority `P0`

## Tham chiếu
- Kế hoạch: `rebuild-upgrade-fix-plan.vi.md`
- Milestone: `M2`
```

## 7. Hướng dẫn import bằng `gh` CLI

### 7.1 Chuẩn bị

```bash
gh auth login
cd /đường/dẫn/repo/stock-pipeline
cp /home/kind-der-sonne/.opencode/plan/github-issues-import.py .
cp /home/kind-der-sonne/.opencode/plan/github-issues-backlog.json .
```

### 7.2 Dry-run (không tạo gì)

```bash
python github-issues-import.py --dry-run
python github-issues-import.py --dry-run --only M0,M1
```

### 7.3 Tạo labels + milestones + issues

```bash
python github-issues-import.py --apply
```

### 7.4 Tạo theo từng đợt (khuyến nghị)

```bash
python github-issues-import.py --apply --only M0
python github-issues-import.py --apply --only M1
python github-issues-import.py --apply --only BUG-01,BUG-02,BUG-03
```

### 7.5 Chỉ tạo label/milestone, chưa tạo issue

```bash
python github-issues-import.py --apply --skip-issues
```

### 7.6 Ghi chú idempotency

- Script kiểm tra tiêu đề bắt đầu bằng `[ID]` trước khi tạo, nên chạy lại không sinh trùng.
- Label đã tồn tại sẽ được bỏ qua; milestone đã tồn tại sẽ được bỏ qua.
- Mặc định bỏ qua priority `P3`; thêm `--include-p3` nếu muốn tạo cả issue tùy chọn.

## 8. GitHub Project board

```bash
# Tạo project (beta)
gh project create --owner <owner> --title "Stock ELT Pipeline"

# Liệt kê project
gh project list --owner <owner>
```

Cột đề xuất: **Backlog → Ready → In Progress → Review → Done**.

Automation gợi ý:
- Issue được thêm vào project → `Backlog`.
- Có assignee → `In Progress`.
- Có PR liên kết → `Review`.
- PR merged/issue closed → `Done`.

## 9. Critical path & thứ tự ưu tiên

```text
M0-01 (rotate secret)
  └─ M0-02 (freeze legacy) ─ M0-03 (repo hygiene) ─ M0-04 (backup)
       └─ M1-01 (deps) ─ M1-02 (config) ─ M1-04 (http)
            ├─ M2-01 (DDL) ─ M2-04 (upsert) ─ M2-05 (pipeline) ─ M2-07 (idempotent test)
            │    └─ M3-06 (companies snapshot)
            └─ M3-01/02 (extract) ─ M3-03 (transform) ─ M3-04 (lake) ─ M3-05 (elt pipeline)
                 └─ M4-01 (DDL) ─ M4-03 (dim_companies) ─ M4-04/05 (facts) ─ M4-07 (test)
                      └─ M5-01/02 (API) ─ M5-04 (contract)
                           └─ M6-01/02 (DAG) ─ M6-03 (backfill) ─ M6-05 (compose)
                                └─ M7-* (quality/CI) ─ M8-* (docs) ─ M9-* (parity/cutover)
```

Nếu chỉ có 1 tuần, làm theo thứ tự:

1. `M0-01`, `M0-02`, `M0-03`, `M0-04`
2. `BUG-01`, `BUG-02`, `BUG-03`, `BUG-04`, `BUG-05`
3. `M1-01`, `M1-02`, `M1-04`, `M2-01`, `M2-04`, `M2-05`, `M2-07`
4. `BUG-06`, `BUG-07`, `BUG-08`, `BUG-24`

## 10. Kế hoạch sprint gợi ý

| Sprint | Thời lượng | Nội dung | Kết quả |
|---|---|---|---|
| Sprint 0 | 1–2 ngày | M0 | An toàn, legacy đóng băng, repo sạch |
| Sprint 1 | 1 tuần | M1 | Khung chạy test, config, HTTP client |
| Sprint 2–3 | 2 tuần | M2 | ETL Postgres idempotent |
| Sprint 4 | 1 tuần | M3 | Lake news/OHLC + Parquet |
| Sprint 5–6 | 2 tuần | M4 | DuckDB star schema idempotent |
| Sprint 7 | 1 tuần | M5 | API tương thích + contract test |
| Sprint 8 | 1 tuần | M6 | DAG, backfill, Docker Compose |
| Sprint 9 | 1 tuần | M7 | CI, quality, e2e |
| Sprint 10 | 1 tuần | M8 | README, data dictionary, runbook |
| Sprint 11 | 1 tuần | M9 | Parity, cutover, decommission |

## 11. Definition of Ready / Done

### Definition of Ready (issue sẵn sàng làm)
- [ ] Có mô tả, phạm vi, tiêu chí chấp nhận.
- [ ] Có label type/area/priority/size/phase.
- [ ] Có milestone và phụ thuộc rõ.
- [ ] Ước lượng <= 2 ngày; nếu lớn hơn thì tách nhỏ.

### Definition of Done (issue hoàn thành)
- [ ] Code đã merge, không còn TODO trong phạm vi.
- [ ] Test liên quan pass, coverage không giảm.
- [ ] Không thêm secret/path tuyệt đối.
- [ ] Tài liệu/README cập nhật nếu hành vi thay đổi.
- [ ] Manifest/log ghi đủ run_id và row counts (nếu là pipeline).
- [ ] Issue đóng và Project board chuyển Done.

## 12. Ghi chú
- Issue `P3` (`M9-06` SCD2) là tùy chọn, mặc định script bỏ qua.
- Các bug `BUG-*` là ticket độc lập nhưng nằm trong epic/milestone tương ứng; khi làm task có thể tham chiếu bug để đóng kèm.
- Không đưa dữ liệu thật/secret vào issue body.
