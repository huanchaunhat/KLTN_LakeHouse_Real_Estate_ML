# LakeHouse cho dữ liệu bất động sản TP.HCM

Hệ thống Lakehouse thu thập tin đăng bất động sản TP.HCM từ Nhà Tốt mỗi ngày, xử lý theo
kiến trúc Medallion (Landing → Bronze → Silver → Gold), rồi dùng tầng Gold cho ba việc:
dashboard phân tích trên Superset, mô hình dự đoán giá bán và mô hình gợi ý bất động sản.

## Kiến trúc hệ thống

![Sơ đồ kiến trúc hệ thống LakeHouse](.image/kien_truc_he_thong.png)

## Luồng dữ liệu

```
Nhà Tốt API ──crawl──┐
File CSV ────────────┴─> Landing (MinIO, JSON)
                           │  Spark: load_bronze.py
                           ▼
                         Bronze (Delta)
                           │  dbt: staging → silver
                           ▼
                         Silver: listing_current, listing_history, listing_quarantine
                           │  dbt: intermediate → gold
                           ▼
                         Gold: dim_*, fct_listing*, agg_* , ml_*
                           │
       ┌───────────────────┼────────────────────────┐
       ▼                   ▼                        ▼
   Superset           Train giá (XGBoost)       Train gợi ý
   (Spark Thrift)     → MLflow → FastAPI        → MLflow → API gợi ý + web demo
```

Dữ liệu nằm trên MinIO (`s3a://lakehouse/...`), bảng được đăng ký trong Hive Metastore,
định dạng Delta Lake. Thiết kế bảng Gold (star schema): [dbt/STAR_SCHEMA_DESIGN.md](dbt/STAR_SCHEMA_DESIGN.md).

## Công nghệ

| Thành phần | Công nghệ |
|---|---|
| Điều phối | Apache Airflow |
| Lưu trữ | MinIO (S3), Delta Lake |
| Catalog | Hive Metastore (MySQL) |
| Xử lý | Apache Spark 3.3, Spark Thrift Server |
| Biến đổi | dbt (dbt-spark) |
| Mô hình | scikit-learn, XGBoost, Optuna, MLflow |
| Phục vụ | FastAPI |
| Trực quan | Apache Superset |
| Hạ tầng | Docker Compose |

## Cấu trúc thư mục

```
airflow/           Dockerfile, cấu hình, DAG
  dags/end_to_end_pipeline.py        crawl → Bronze → dbt; ingest CSV; train model giá
  dags/train_recommendation_model.py train model gợi ý
scripts/           crawl Nhà Tốt, nạp CSV, load Bronze, train model giá
dbt/               models: staging, silver, intermediate, gold (dimensions, facts, marts, ml)
recommendation/    code huấn luyện, đánh giá, đóng gói model gợi ý
api/               FastAPI: dự đoán giá (api/app/main.py) và gợi ý (api/app/recommendation/)
web/               giao diện demo gợi ý và dự đoán giá
superset/          sinh 5 dashboard Superset từ code
notebooks/         so sánh và tinh chỉnh model giá
spark/, hive-metastore/, mysql/   cấu hình hạ tầng
data/mau_tin_dang.csv             file CSV mẫu để nạp tay
```

## Pipeline trên Airflow

| DAG | Lịch | Việc làm |
|---|---|---|
| `end_to_end_lakehouse_pipeline` | hằng ngày | crawl id → crawl chi tiết → load Bronze → dbt run/test Silver → dbt run/test Gold; Chủ nhật thêm OPTIMIZE/VACUUM Delta |
| `ingest_csv_pipeline` | chạy tay | nạp một file CSV vào Landing rồi đi tiếp như trên. Trigger với config `{"csv_file": "<tên file>.csv"}` |
| `train_price_model` | sau khi Gold qua test, chỉ thứ Hai (hoặc chạy tay) | train XGBoost trên `gold.ml_price_features`, ghi MLflow, gắn alias `champion` nếu tốt hơn bản cũ, reload FastAPI |
| `train_recommendation_model` | sau khi Gold qua test | train, đăng ký và triển khai model gợi ý |


## Yêu cầu môi trường

| Hạng mục | Yêu cầu |
|---|---|
| Hệ điều hành | Linux x86_64, hoặc Windows 10/11 với WSL2 + Docker Desktop |
| Docker | Docker Engine 24+ với Docker Compose v2 (lệnh `docker compose`, không phải `docker-compose` cũ) |
| RAM | máy 16 GB; Docker được dùng ít nhất 8 GB. Cả hệ thống lúc chạy pipeline dùng khoảng 7 GB |
| Ổ đĩa | trống ít nhất 25 GB: image khoảng 10 GB, phần còn lại cho dữ liệu MinIO, MySQL, Postgres |
| Mạng | cần Internet để build image (tải từ Docker Hub, PyPI, Maven) và để crawl Nhà Tốt |
| Công cụ trên máy | `git`, `wget`, `python3` và gói `python3-venv` (cho script dựng dashboard) |

Trên Ubuntu cài các công cụ trên bằng:

```bash
sudo apt install -y git wget python3 python3-venv
```

Windows: clone repo **bên trong WSL2** (ví dụ `~/projects`), không clone vào ổ `C:` rồi
mở từ WSL, và cấp đủ RAM cho WSL trong `.wslconfig`.

Các cổng sau trên máy phải đang trống: 3307, 3308, 4040, 5001, 5433, 7077, 8000, 8081,
8088, 8089, 8501, 9000, 9001, 9083, 10000. Kiểm tra nhanh: `ss -ltn`.

## Chạy trên máy mới


**1. Chuẩn bị.**
- File `.env` có sẵn trong repo, không cần sửa gì.
  Giữ `COMPOSE_PROJECT_NAME=kltn`, vì các service gợi ý dùng image tên `kltn-fastapi`.
- Tải jar AWS SDK (hơn 100 MB nên không đưa vào git), Airflow cần nó để chạy Spark:

```bash
wget -P airflow/jars https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

**2. Build và bật hệ thống.**

```bash
docker compose build     
docker compose up -d
```

Phải `build` trước: `recommendation-api` và `recommendation-worker` dùng lại image của
`fastapi`, không tự build. Airflow tự tạo user `admin/admin`, kết nối `spark_default` và
pool `ml_training`.

**3. Có dữ liệu.** Dữ liệu MinIO không theo git. Chọn một trong hai:
- vào Airflow (http://localhost:8088). DAG mới tạo đều đang tạm dừng: bật
  `end_to_end_lakehouse_pipeline` rồi trigger để crawl và dựng Bronze → Silver → Gold;
- hoặc copy dữ liệu MinIO (và volume MySQL của Hive Metastore) từ máy cũ sang.

**4. Train model.** Khi Gold xong, bật và trigger tay `train_price_model` và
`train_recommendation_model` (DAG giá tự chạy chỉ vào thứ Hai). Trước khi có model,
FastAPI và API gợi ý vẫn chạy nhưng báo lỗi khi gọi dự đoán.

**5. Dashboard Superset** (lần đầu):

```bash
docker compose exec superset superset fab create-admin \
  --username admin --password admin \
  --firstname Admin --lastname User --email admin@example.com
python3 -m venv .venv && .venv/bin/pip install pyyaml   # script tự dùng .venv nếu có
bash superset/import_dashboards.sh
```

Script dựng 5 dashboard (Tổng quan thị trường, Mặt bằng giá, Phân khúc và cơ cấu,
Biến động theo thời gian, Chuyên sâu theo loại hình).

**6. Web demo** gợi ý và dự đoán giá: đã chạy cùng bước 2, mở http://localhost:8501.
Xem thêm [web/README.md](web/README.md).

## Địa chỉ dịch vụ

| Dịch vụ | URL | Đăng nhập |
|---|---|---|
| Airflow | http://localhost:8088 | admin / admin |
| Superset | http://localhost:8089 | admin / admin |
| MLflow | http://localhost:5001 | |
| FastAPI dự đoán giá | http://localhost:8000/docs | |
| Web demo gợi ý | http://localhost:8501 | |
| Spark Master | http://localhost:8081 | |
| MinIO Console | http://localhost:9001 | theo `.env` |
| Spark Thrift (JDBC) | `localhost:10000` | |

