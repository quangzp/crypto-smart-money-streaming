# Version Pins — T1.7 (INFRA FREEZE theo AD6)

> Pin mọi thành phần trước đầu tuần 2. Sau freeze: chỉ viết artifact, không nâng version.
> Đổi version sau freeze = hỏi cả team + ghi vào bảng "Thay đổi" cuối file.
> Nguồn: `docs/design/infra-ram.md` (đo T1.4, 2026-09-28) · `pyproject.toml` 2 module · CI.

## 1. Cluster & tooling (chốt từ T1.4)

| Thành phần | Version | Ghi chú |
|---|---|---|
| kind | v0.33.0 | |
| Node image | `kindest/node:v1.34.0` | |
| helm | v4.3.0 | |
| kubectl | v1.30.2 | kèm Docker Desktop |
| Docker Desktop | 27.2.0 | WSL2, VM cap 12.4 GB |
| StorageClass | `standard` (local-path) | ship sẵn kind ≥0.33 |

## 2. Helm charts + images (catalog `bitnamilegacy` frozen)

| Chart | Version | App |
|---|---|---|
| `bitnami/kafka` | 32.4.3 | Kafka 4.0.0 (KRaft combined, 1 broker) |
| `bitnami/minio` | 17.0.21 | MinIO 2025.7.23 (+ console 2.0.2) |
| `bitnami/postgresql` | 16.4.14 | PostgreSQL 17.4.0 |
| `metrics-server` | 3.14.0 | v0.9.0 |

Image tags pin `bitnamilegacy` (frozen catalog — bitnami/containers#83267): bảng đầy đủ tại
`docs/design/infra-ram.md` §2. Chart postgres giữ 16.4.14 (pre-freeze) vì chart 18.x pair
với PG 18.6 post-freeze.

## 3. Application (Python)

| Thành phần | Pin | Nơi khai báo |
|---|---|---|
| Python | ≥3.12 (CI chạy 3.12) | `requires-python` cả 2 module |
| pydantic | ≥2.9 | cả 2 module |
| pyyaml | ≥6.0 | cả 2 module |
| httpx | ≥0.27 | simulator |
| tenacity | ≥9.0 | simulator |
| fastapi | ≥0.115 | simulator |
| uvicorn | ≥0.30 | simulator |
| deltalake (delta-rs) | ≥1.0,<2 — đang 1.6.6 | platform (T1.6) |
| pyarrow | ≥18 | platform (T1.6) |
| pytest | ≥8.3 | dev, cả 2 module |
| ruff | ≥0.8 | dev, cả 2 module |

Chính sách: pyproject giữ range floor; version thực tế do CI resolve. Sau freeze, chốt
exact pin bằng lock file (uv/pip-tools) tại T2.5 khi thêm GE + metrics vào CI — thay đổi
dependency từ đó phải qua review cả team.

## 4. Spark + Delta runtime (chốt tại T2.3 — chưa dùng trong repo)

- Mục tiêu: Spark 3.5.x + `delta-spark` đồng bộ Delta protocol với deltalake 1.x
  (bảng bronze T1.6 phải đọc được từ cả hai phía).
- Pin chính thức trước lần chạy production đầu; AD6 cấm thêm infra mới sau freeze.

## 5. CI (`.github/workflows/ci.yml`)

| Thành phần | Pin |
|---|---|
| `actions/checkout` | v4 |
| `actions/setup-python` | v5 |
| `python-version` | "3.12" |
| lint job | `ruff check .` + `ruff format --check .` |
| test jobs | pytest trong `simulator/` và `platform/` |
| docker job | build `platform/Dockerfile` |

## Thay đổi

- 2026-10-10: khởi tạo từ `infra-ram.md` §2 + pyproject; T1.6 thêm deltalake + pyarrow.
