# stock_etl

Pipeline dữ liệu chứng khoán end-to-end: ETL từ nguồn API → PostgreSQL và ELT → Data Lake → DuckDB warehouse → Flask API cho Power BI.

> **Trạng thái:** đang ở giai đoạn tái tạo (M0). Mã nguồn mới sẽ được triển khai theo kế hoạch trong [`docs/plan/`](docs/plan/).

## Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [`docs/plan/rebuild-upgrade-fix-plan.vi.md`](docs/plan/rebuild-upgrade-fix-plan.vi.md) | Kế hoạch tái tạo – nâng cấp – sửa lỗi đầy đủ (kiểm kê, 28 lỗi, kiến trúc đích, lộ trình M0–M9, test, CI, cutover) |
| [`docs/plan/github-issues-backlog.vi.md`](docs/plan/github-issues-backlog.vi.md) | Backlog 97 ticket thiết kế (10 epic, 45 task, 28 bug, 10 test, 4 docs); **94 ticket đã tạo trên GitHub**, 3 ticket P3 tùy chọn chưa tạo |
| [`docs/plan/github-issues-backlog.json`](docs/plan/github-issues-backlog.json) | Nguồn dữ liệu chuẩn của backlog (importable) |
| [`scripts/github-issues-import.py`](scripts/github-issues-import.py) | Script import backlog lên GitHub Issues qua `gh` CLI (idempotent) |

## Kiến trúc mục tiêu

```text
SEC-API ─┐
Alpha Vantage ─┼─> extract ─> raw (JSON/Parquet) ─> transform ─> curated Parquet
Polygon ─┘                                                    │
                                                              ├─> PostgreSQL (datasource)
                                                              ├─> Lake (LocalFS | HDFS)
                                                              └─> DuckDB (star schema)
                                                                     └─> Flask API ─> Power BI
```

- Data Lake mặc định **local Parquet**, có adapter **HDFS** tùy chọn; Spark là engine tùy chọn.
- `dim_companies` dùng **SCD1** (1 dòng/mã, upsert).
- Mã nguồn cũ (`../etl-app/`) được giữ làm legacy chỉ đọc để đối chiếu parity.

## Lộ trình

| Milestone | Nội dung |
|---|---|
| M0 | An toàn, rotate secret, đóng băng legacy, dọn repo |
| M1 | Khung nền tảng: config 12-factor, logging, HTTP client, test |
| M2 | ETL PostgreSQL idempotent |
| M3 | Data Lake & crawlers (news, OHLC, Parquet) |
| M4 | DuckDB warehouse (dim/fact, quality) |
| M5 | Flask API tương thích + pagination/health |
| M6 | Airflow DAG, backfill, Docker Compose |
| M7 | Test coverage, quality rules, CI |
| M8 | Tài liệu, data dictionary, runbook, đóng gói |
| M9 | Parity, cutover, decommission |

Chi tiết từng ticket: xem backlog hoặc tab **Issues** của repo.

## Bắt đầu

```bash
# Xem kế hoạch
less docs/plan/rebuild-upgrade-fix-plan.vi.md

# Import backlog lên GitHub (repo hiện tại)
python scripts/github-issues-import.py --dry-run
python scripts/github-issues-import.py --apply
```

Hướng dẫn cài đặt và vận hành sẽ được bổ sung ở M1 và M8.
