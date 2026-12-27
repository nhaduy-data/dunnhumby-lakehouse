# Lakehouse dunnhumby – hướng dẫn dựng stack (TV1)

> Các mục có `<…>` điền sau khi đo trên máy thật.

## 1. Chuẩn bị
- Windows: Docker Desktop (WSL 2 engine, bật WSL integration cho Ubuntu); `.wslconfig` đặt `memory=10GB` trở lên.
- Chạy repo trong ổ Linux (`~/...`), không chạy từ `/mnt/c` hay OneDrive.
- Python 3.9+ (chỉ dùng thư viện chuẩn).
- 8 file CSV gốc đặt ở `goc/` (hoặc trỏ chỗ khác bằng biến `RAW_HOST_DIR`) (link: dunnhumby Source Files, mục "The Complete Journey").

## 2. Cấu trúc repo
```
landing/                  vùng landing (không đưa lên git)
goc/                      8 file CSV gốc (không đưa lên git)
mau/                      dữ liệu mẫu từ make_samples.sql (không đưa lên git)
ingest/land_week.py       thả 1 tuần vào landing
ingest/make_bad_week.py   tạo file tuần lỗi để thử
spark/jobs/               common.py, bronze.py, silver.py (TV2)
airflow/dags/             dunnhumby_weekly.py, dq_checks.py (TV4); airflow/Dockerfile (TV4)
.github/workflows/ci.yml  kiểm tra tự động mỗi lần push (TV1)
conf/superset/            image + cấu hình Superset (TV1)
dbt/                      project dbt-trino (TV3)
sql/init_schemas.sql      tạo schema bronze/silver/gold
sql/check_counts.sql      câu đối chiếu số dòng của cả nhóm
scripts/measure_ram.sh    đo RAM container
docker-compose.yml
```

## 3. Bật stack
Chạy trong terminal Ubuntu (WSL), ở thư mục repo:
```bash
docker compose up -d                                        # core: seaweedfs, iceberg-rest
docker compose --profile batch up -d --build spark          # + Spark Connect (TV2)
docker compose --profile batch up -d --build                # + Airflow (TV4); lần đầu build image ~2-3 phút
docker compose --profile serve up -d --build                # + Trino, Metabase, Superset (TV3)
docker compose --profile batch --profile serve up -d --build   # bật tất cả (cần ~10 GB RAM cho WSL)
docker compose --profile batch --profile serve ps           # xem trạng thái
docker compose --profile batch --profile serve stop         # tắt, giữ dữ liệu
docker compose --profile batch --profile serve down         # xoá container, vẫn giữ dữ liệu (thêm -v để xoá sạch)
```
Lệnh `stop`/`down` phải có **đủ** các cờ `--profile` đang bật: thiếu `--profile serve` thì Trino, Metabase, Superset
vẫn chạy (compose bỏ qua dịch vụ thuộc profile không được nêu).

Dùng dữ liệu mẫu thay landing thật: thêm `LANDING_HOST_DIR=./mau/landing` trước lệnh `docker compose`.

| Dịch vụ | Từ máy (trình duyệt / CLI) | Trong mạng docker | Tài khoản |
|---|---|---|---|
| Trino | http://localhost:8085 | `trino:8080` | user bất kỳ, không mật khẩu |
| Metabase | http://localhost:3000 | `metabase:3000` | tự tạo admin ở lần mở đầu |
| Superset | http://localhost:8088 | `superset:8088` | `admin` / `admin` (đổi bằng biến `SUPERSET_ADMIN_PASSWORD`) |
| Airflow | http://localhost:8080 | `airflow-apiserver:8080` | không cần đăng nhập (ai cũng là admin) |
| Spark Connect | sc://localhost:15002 (UI :4040) | `sc://spark:15002` | – |
| SeaweedFS S3 | http://localhost:8333 (filer :8888) | `http://seaweedfs:8333` | `lakeadmin` / `lakepassword`, bucket `warehouse` |
| Iceberg REST | http://localhost:8181 | `http://iceberg-rest:8181` | – |

Metabase kết nối Trino: loại **Starburst (Trino)**, host `trino`, port `8080`, catalog `lake`, schema `gold`, user bất kỳ, SSL tắt.

Superset: kết nối **Lakehouse (Trino)** (`trino://superset@trino:8080/lake`) được tạo sẵn ở lần bật đầu.
Nếu không thấy: Settings → Database Connections → + Database → Trino → dán URI trên.
Lần đầu cần build image (~2-3 phút): `docker compose --profile serve build superset`.
Superset dùng thêm ~0,5-0,8 GiB RAM (giới hạn 1,2 GiB).

Sau khi bật lần đầu (cần profile serve):
```bash
docker exec -i bde-trino trino --catalog lake -f /sql/init_schemas.sql
# kỳ vọng: SHOW SCHEMAS FROM lake có bronze, silver, gold
```

## 4. Thả dữ liệu vào landing
```bash
python ingest/land_week.py --week 60      # -> landing/transactions/week_060.csv (28.137 dòng), landing/causal/week_060.csv (373.797 dòng) + 6 bảng tham chiếu
python ingest/land_week.py --week 61      # 28.789 dòng
python ingest/land_week.py --week 62      # 26.745 dòng
```
- Chạy lại cùng tuần thì file được ghi đè, số dòng không đổi.
- Causal: cần `goc/causal_data.csv`. Tuần 9-101 tạo `landing/causal/week_NNN.csv` (tuần 61: 420.657, tuần 62: 355.562 dòng).
  Tuần 1-8 và 102 không có causal: script in thông báo, không tạo file, không báo lỗi (`--week 5` thoát mã 0).
  Thiếu file `causal_data.csv` thì chỉ bỏ qua phần causal.
- Thời gian một tuần (giao dịch + causal + 6 bảng tham chiếu): 6-8 giây, đo 27/12/2026; phần lớn là quét causal_data.csv (~700 MB).
- Đổi đường dẫn bằng `--raw-dir`, `--landing-dir` hoặc biến môi trường `RAW_DIR`, `LANDING_DIR`.
- Trong container Airflow (biến `RAW_DIR`, `LANDING_DIR` đã đặt sẵn): `python /opt/airflow/ingest/land_week.py --week 60`.

File tuần lỗi để thử (ngày 6–7):
```bash
python ingest/make_bad_week.py --week 63 --rows 300   # 300 dòng QUANTITY âm
```

## 5. Đối chiếu và đo
```bash
docker exec -i bde-trino trino --catalog lake -f /sql/check_counts.sql
bash scripts/measure_ram.sh
```
| Nhóm container | RAM đo được (10/12/2026, stack rảnh) | Giới hạn mem_limit |
|---|---|---|
| core: seaweedfs + iceberg-rest | ~0,31 GiB (214 + 108 MiB) | 1,25 GiB |
| batch: spark + airflow (db, apiserver, scheduler, dag-processor) | ~1,14 GiB (spark 592 MiB, airflow 572 MiB) | 5,0 GiB |
| serve: trino + metabase | ~2,18 GiB (907 MiB + 1,30 GiB) | 3,0 GiB |
| **tổng** | **~3,6 GiB** | **~9,3 GiB** |

Số đo khi chưa chạy job; Spark sẽ tăng (tới 2 GiB) khi chạy bronze/silver, cần đo lại ngày 6-7.
Metabase dùng ~88-90% giới hạn: nếu bị tắt đột ngột, tăng `mem_limit` lên `2g`.

## 6. Kiểm tra tự động (GitHub Actions)
`.github/workflows/ci.yml` chạy ở mỗi lần push và mỗi Pull Request (tab **Actions** trên GitHub):
1. `python -m py_compile` cho mọi file `.py` trong repo
2. `dbt parse` cho project `dbt/` (bắt lỗi `ref()`/`source()` sai, không cần Trino)
3. `docker compose config` (bắt lỗi cú pháp docker-compose.yml)

PR có dấu ✗ đỏ thì chưa gộp vào `main`. Bấm **Details** để xem bước nào hỏng.

## 7. Thay đổi so với docker-compose của capstone
- Bỏ `postgres` (OLTP nguồn), `kafka`, `connect` (Debezium) và profile `ingest`; Spark chuyển sang profile `batch`.
- Bỏ gói `spark-sql-kafka` trong `conf/spark-defaults.conf`.
- Cấu hình SeaweedFS và Trino chép vào `conf/` (capstone trỏ ra `../L11_lakehouse_iceberg/`); `lake.properties` dùng `fs.s3.enabled` (tên mới từ Trino 48x, `fs.native-s3.enabled` là tên cũ).
- Thêm Superset 6.0.0 + driver Trino (profile `serve`, cổng 8088).
- Spark: `./landing:/data/landing:ro`.
- Airflow: `./landing:/data/landing` (đọc-ghi, `airflow-init` chmod cho user 50000), `./goc:/data/raw:ro`,
  `./ingest:/opt/airflow/ingest:ro`, `./dbt:/opt/airflow/dbt`; biến `RAW_DIR`, `LANDING_DIR`.
- Trino: thêm `./sql:/sql:ro` để chạy file SQL của nhóm.
- Tên container đổi tiền tố `cap-` thành `bde-`.
- `airflow/Dockerfile`: gộp bản capstone với phần TV4 thêm (dbt-core, dbt-trino, PYTHONPATH), build từ `apache/airflow:slim-3.3.2-python3.12` nên không cần build capstone trước.
- Airflow có thêm biến `PIPELINE_MODE` (mặc định `dq_mock`; ngày 6-7 chạy `PIPELINE_MODE=real docker compose ...`), `LAND_WEEK_SCRIPT=/opt/airflow/ingest/land_week.py`, `DBT_PROJECT_DIR`, `DBT_PROFILES_DIR`.
