-- Tạo dữ liệu mẫu cho tuần thử (chạy bằng DuckDB, khoảng 30 giây).
-- Đặt 7 file CSV gốc của dunnhumby (trừ causal_data.csv) vào thư mục goc/, tạo sẵn các thư mục
-- mau/landing/transactions, mau/landing/reference, mau/seeds rồi chạy: duckdb -c ".read make_samples.sql"

-- 1. Vùng nhận file (landing): đúng định dạng TV1 sẽ tạo. Giao dịch tách theo tuần, giữ nguyên cột gốc.
COPY (SELECT * FROM read_csv('goc/transaction_data.csv', all_varchar = true) WHERE WEEK_NO = '60') TO 'mau/landing/transactions/week_060.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/transaction_data.csv', all_varchar = true) WHERE WEEK_NO = '61') TO 'mau/landing/transactions/week_061.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/transaction_data.csv', all_varchar = true) WHERE WEEK_NO = '62') TO 'mau/landing/transactions/week_062.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/product.csv', all_varchar = true)) TO 'mau/landing/reference/product.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/hh_demographic.csv', all_varchar = true)) TO 'mau/landing/reference/hh_demographic.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/campaign_desc.csv', all_varchar = true)) TO 'mau/landing/reference/campaign_desc.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/campaign_table.csv', all_varchar = true)) TO 'mau/landing/reference/campaign_table.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/coupon.csv', all_varchar = true)) TO 'mau/landing/reference/coupon.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/coupon_redempt.csv', all_varchar = true)) TO 'mau/landing/reference/coupon_redempt.csv' (HEADER);

-- 2. Silver "đáp án" theo quy tắc làm sạch, dùng làm seed cho dbt (TV3) và để TV2 so kết quả.
CREATE OR REPLACE TABLE tx AS
SELECT * FROM read_csv('goc/transaction_data.csv') WHERE WEEK_NO BETWEEN 60 AND 62;

COPY (
  SELECT BASKET_ID AS basket_id, PRODUCT_ID AS product_id, household_key, STORE_ID AS store_id,
         DAY AS day, WEEK_NO AS week_no, lpad(TRANS_TIME::VARCHAR, 4, '0') AS trans_time,
         QUANTITY AS quantity, SALES_VALUE AS sales_value, RETAIL_DISC AS retail_disc,
         COUPON_DISC AS coupon_disc, COUPON_MATCH_DISC AS coupon_match_disc
  FROM tx WHERE RETAIL_DISC <= 0 ORDER BY week_no, day, basket_id, product_id
) TO 'mau/seeds/silver_transactions.csv' (HEADER);

COPY (
  SELECT *, 'retail_disc dương' AS ly_do FROM tx WHERE RETAIL_DISC > 0
) TO 'mau/seeds/silver_transactions_quarantine.csv' (HEADER);

COPY (
  SELECT PRODUCT_ID AS product_id, MANUFACTURER AS manufacturer,
         coalesce(nullif(trim(DEPARTMENT), ''), 'UNKNOWN') AS department, BRAND AS brand,
         trim(COMMODITY_DESC) AS commodity_desc, trim(SUB_COMMODITY_DESC) AS sub_commodity_desc,
         nullif(trim(CURR_SIZE_OF_PRODUCT), '') AS curr_size_of_product
  FROM read_csv('goc/product.csv', all_varchar = true)
  WHERE PRODUCT_ID::BIGINT IN (SELECT PRODUCT_ID FROM tx)
) TO 'mau/seeds/silver_products.csv' (HEADER);

COPY (SELECT * FROM read_csv('goc/hh_demographic.csv')) TO 'mau/seeds/silver_households.csv' (HEADER);
COPY (SELECT CAMPAIGN AS campaign, DESCRIPTION AS campaign_type, START_DAY AS start_day, END_DAY AS end_day
      FROM read_csv('goc/campaign_desc.csv')) TO 'mau/seeds/silver_campaigns.csv' (HEADER);
COPY (SELECT household_key, CAMPAIGN AS campaign FROM read_csv('goc/campaign_table.csv')) TO 'mau/seeds/silver_campaign_households.csv' (HEADER);
COPY (SELECT household_key, DAY AS day, COUPON_UPC AS coupon_upc, CAMPAIGN AS campaign
      FROM read_csv('goc/coupon_redempt.csv')) TO 'mau/seeds/silver_coupon_redemptions.csv' (HEADER);

-- 3. Bảng số đáp án để mọi người so
SELECT WEEK_NO AS tuan, count(*) AS bronze, count(*) FILTER (WHERE RETAIL_DISC <= 0) AS silver,
       count(*) FILTER (WHERE RETAIL_DISC > 0) AS quarantine, round(sum(SALES_VALUE) FILTER (WHERE RETAIL_DISC <= 0), 2) AS doanh_thu_silver
FROM tx GROUP BY 1 ORDER BY 1;
