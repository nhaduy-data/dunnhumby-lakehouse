# Phan viec TV3: dbt (Gold) & Metabase Dashboard

## 1. Kiem tra moi truong da cai san
Kich hoat moi truong ao Python 3.12 (da cai `dbt-core`, `dbt-trino`, `duckdb`):
```bash
source .venv/bin/activate
dbt --version
duckdb --version
```

## 2. Chay `make_samples.sql` (tao du lieu mau tuan 60-62)
```bash
mkdir -p mau/landing/transactions mau/landing/reference mau/seeds
duckdb < make_samples.sql
```

## 3. Dung stack phan `core` + `serve` (Ngay 1-5)
Chay tu thu muc chua `docker-compose.yml` (hoac `docker/`):
```bash
cd docker
docker compose --profile serve up -d trino metabase
docker compose --profile serve ps
```
*(Luu y: Lenh `--profile serve up -d trino metabase` chi keo theo `seaweedfs`, `create-bucket`, `iceberg-rest` lam dependency (~2,5 GB RAM), khong bat `postgres` va `kafka`).*

## 4. Nap seed & chay dbt (Ngay 1-5 doc lap tren schema `seed`)
```bash
cd dbt
dbt debug
dbt seed
dbt build --vars '{week_no: 60}'
```
Kiem tra tieu chi "Dat khi":
- `dbt build` qua het tat ca test.
- Doanh thu tuan 60 trong `lake.gold.fact_sales` bang `90986.99`.
- Chay tiep `dbt build --vars '{week_no: 61}'`, sau do chay lai `dbt build --vars '{week_no: 61}'` lan nua -> so dong & doanh thu khong doi.
- Chay `dbt build` (khong truyen `week_no`) hoac them tuan 62 (`--vars '{week_no: 62}'`) de co ca 3 tuan 60-62 len dashboard.

## 5. Ket noi Metabase -> Trino
Mo `http://localhost:3000`, them database voi thong so:
- **Database type:** `Starburst (Trino)`
- **Host:** `trino` *(khong dung `localhost` vi Metabase chay trong Docker)*
- **Port:** `8080`
- **Catalog:** `lake`
- **Schema:** `gold`
- **Username:** `metabase` (de trong Password, tat SSL)

Tao 4 bieu do theo 4 cau SQL trong `metabase_queries.sql` va doi chieu so truc tiep tren Trino CLI:
```bash
docker exec -it cap-trino trino --catalog lake --schema gold
```

## 6. Khi ghep noi voi nhom (Ngay 6)
Khi da co `lake.silver.*` that do TV2 tao ra, chay full-refresh 1 lan de xoa du lieu `seed` cu trong `gold` va doc tu `silver`:
```bash
dbt build --full-refresh --vars '{silver_schema: silver, week_no: 60}'
```
*(Luu y: khi `silver_schema` khac `seed`, `dbt_project.yml` tu dong bo qua `dbt seed` de khong mat ~2,5 phut nap lai seed moi tuan. Khi TV4 goi `dbt build` tu ben trong container Airflow, truyen them `--target docker` hoac dat bien moi truong `DBT_TRINO_HOST=trino` va `DBT_TRINO_PORT=8080`).*

## 7. Xem lineage graph de demo (Ngay 7)
```bash
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir . --port 8081
```
