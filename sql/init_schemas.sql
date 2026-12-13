-- Tạo 3 schema của lakehouse trong catalog lake (chạy 1 lần sau khi bật stack).
-- Nếu Iceberg REST catalog của capstone không có warehouse mặc định,
-- thêm WITH (location = 's3://<bucket>/<schema>') theo bucket trong compose.
CREATE SCHEMA IF NOT EXISTS lake.bronze;
CREATE SCHEMA IF NOT EXISTS lake.silver;
CREATE SCHEMA IF NOT EXISTS lake.gold;

SHOW SCHEMAS FROM lake;
