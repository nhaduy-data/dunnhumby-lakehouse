-- Dữ liệu mẫu cho phần mở rộng causal_data (chạy bằng DuckDB, khoảng 30 giây).
-- Chép thêm causal_data.csv (khoảng 700 MB) vào goc/, tạo sẵn thư mục mau/landing/causal rồi chạy:
--   duckdb -c ".read make_samples_causal.sql"
-- Chạy ở cùng thư mục với make_samples.sql (cạnh goc/ và mau/).

-- 1. Landing: causal_data của tuần 60-62, giữ nguyên cột và giá trị gốc (TV2 dùng)
COPY (SELECT * FROM read_csv('goc/causal_data.csv', all_varchar = true) WHERE WEEK_NO = '60') TO 'mau/landing/causal/week_060.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/causal_data.csv', all_varchar = true) WHERE WEEK_NO = '61') TO 'mau/landing/causal/week_061.csv' (HEADER);
COPY (SELECT * FROM read_csv('goc/causal_data.csv', all_varchar = true) WHERE WEEK_NO = '62') TO 'mau/landing/causal/week_062.csv' (HEADER);

-- 2. Silver "đáp án": mỗi (sản phẩm, cửa hàng, tuần) một dòng.
--    File gốc có cặp dòng trùng khoá: một dòng display = '0', dòng kia khác '0' (hiếm khi mailer cũng lệch).
--    Quy tắc gộp: lấy max(display) và max(mailer), tức là giữ mã khác '0'.
CREATE OR REPLACE TABLE causal_silver AS
SELECT CAST(PRODUCT_ID AS BIGINT) AS product_id,
       CAST(STORE_ID AS INTEGER)  AS store_id,
       CAST(WEEK_NO AS INTEGER)   AS week_no,
       max(display)               AS display,
       max(mailer)                AS mailer,
       max(display) <> '0'        AS on_display,
       max(mailer) <> '0'         AS in_mailer
FROM read_csv('goc/causal_data.csv', all_varchar = true)
WHERE WEEK_NO IN ('60', '61', '62')
GROUP BY 1, 2, 3;

-- Giao dịch sạch tuần 60-62 (cùng quy tắc với make_samples.sql)
CREATE OR REPLACE TABLE tx_clean AS
SELECT BASKET_ID AS basket_id, PRODUCT_ID AS product_id, STORE_ID AS store_id,
       WEEK_NO AS week_no, SALES_VALUE AS sales_value
FROM read_csv('goc/transaction_data.csv')
WHERE WEEK_NO BETWEEN 60 AND 62 AND RETAIL_DISC <= 0;

-- Seed cho TV3: chỉ giữ các dòng causal khớp với giao dịch 3 tuần mẫu (vài chục nghìn dòng thay vì hơn 1 triệu),
-- vì dbt seed nạp chậm. Mart dùng LEFT JOIN nên kết quả không đổi.
COPY (
  SELECT c.* FROM causal_silver c
  WHERE EXISTS (SELECT 1 FROM tx_clean t
                WHERE t.product_id = c.product_id AND t.store_id = c.store_id AND t.week_no = c.week_no)
  ORDER BY week_no, product_id, store_id
) TO 'mau/seeds/silver_causal.csv' (HEADER);

-- 3. Đáp án mart_promo_sales: doanh thu theo tuần và loại khuyến mãi
COPY (
  SELECT t.week_no,
         CASE WHEN c.on_display AND c.in_mailer THEN 'display_and_mailer'
              WHEN c.on_display THEN 'display_only'
              WHEN c.in_mailer THEN 'mailer_only'
              ELSE 'none' END                AS promo_type,
         count(*)                            AS line_count,
         round(sum(t.sales_value), 2)        AS total_sales_value
  FROM tx_clean t
  LEFT JOIN causal_silver c
    ON c.product_id = t.product_id AND c.store_id = t.store_id AND c.week_no = t.week_no
  GROUP BY 1, 2
  ORDER BY 1, 2
) TO 'mau/seeds/answer_mart_promo_sales.csv' (HEADER);

-- 3b. Đáp án mart_promo_department: doanh thu theo tuần, ngành hàng và loại khuyến mãi
COPY (
  SELECT t.week_no,
         coalesce(nullif(trim(p.DEPARTMENT), ''), 'UNKNOWN') AS department,
         CASE WHEN c.on_display AND c.in_mailer THEN 'display_and_mailer'
              WHEN c.on_display THEN 'display_only'
              WHEN c.in_mailer THEN 'mailer_only'
              ELSE 'none' END                AS promo_type,
         count(*)                            AS line_count,
         round(sum(t.sales_value), 2)        AS total_sales_value
  FROM tx_clean t
  JOIN read_csv('goc/product.csv', all_varchar = true) p
    ON CAST(p.PRODUCT_ID AS BIGINT) = t.product_id
  LEFT JOIN causal_silver c
    ON c.product_id = t.product_id AND c.store_id = t.store_id AND c.week_no = t.week_no
  GROUP BY 1, 2, 3
  ORDER BY 1, 2, 3
) TO 'mau/seeds/answer_mart_promo_department.csv' (HEADER);

-- 4. In ra số dòng để đối chiếu với kế hoạch
SELECT 'silver_causal (đủ)' AS bang, week_no, count(*) AS so_dong FROM causal_silver GROUP BY 2
UNION ALL
SELECT 'silver_causal (seed)', week_no, count(*) FROM read_csv('mau/seeds/silver_causal.csv') GROUP BY 2
ORDER BY 1, 2;
