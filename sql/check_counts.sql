-- Câu đối chiếu chung của nhóm (TV1). Chạy trên Trino:
--   trino --server http://localhost:8080 --catalog lake -f sql/check_counts.sql
-- Giả định: mọi bảng giao dịch có cột week_no (tên viết thường, đúng hợp đồng mục 2).
-- Bảng nào chưa tạo thì xóa khối tương ứng trong UNION ALL, nếu không Trino báo lỗi.

-- 1) Số dòng giao dịch theo tuần ở ba lớp
WITH counts AS (
    SELECT 'bronze.transactions' AS tbl, CAST(week_no AS integer) AS week_no, count(*) AS n
    FROM lake.bronze.transactions GROUP BY 2
    UNION ALL
    SELECT 'silver.transactions', CAST(week_no AS integer), count(*)
    FROM lake.silver.transactions GROUP BY 2
    UNION ALL
    SELECT 'silver.transactions_quarantine', CAST(week_no AS integer), count(*)
    FROM lake.silver.transactions_quarantine GROUP BY 2
    UNION ALL
    SELECT 'gold.fact_sales', CAST(week_no AS integer), count(*)
    FROM lake.gold.fact_sales GROUP BY 2
)
SELECT week_no,
       sum(n) FILTER (WHERE tbl = 'bronze.transactions')            AS bronze,
       sum(n) FILTER (WHERE tbl = 'silver.transactions')            AS silver,
       sum(n) FILTER (WHERE tbl = 'silver.transactions_quarantine') AS quarantine,
       sum(n) FILTER (WHERE tbl = 'gold.fact_sales')                AS gold
FROM counts
GROUP BY week_no
ORDER BY week_no;

-- 2) So với bảng đáp án tuần 60-62 (cột ok = true là khớp)
WITH expected (week_no, bronze, silver, quarantine) AS (
    VALUES (60, 28137, 28131, 6), (61, 28789, 28788, 1), (62, 26745, 26744, 1)
),
b AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.bronze.transactions GROUP BY 1),
s AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.silver.transactions GROUP BY 1),
q AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.silver.transactions_quarantine GROUP BY 1),
g AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.gold.fact_sales GROUP BY 1)
SELECT e.week_no,
       e.bronze, b.n AS bronze_thuc_te,
       e.silver, s.n AS silver_thuc_te,
       e.quarantine, coalesce(q.n, 0) AS quarantine_thuc_te,
       g.n AS gold_thuc_te,
       (b.n = e.bronze AND s.n = e.silver AND coalesce(q.n, 0) = e.quarantine
        AND b.n = s.n + coalesce(q.n, 0) AND g.n = s.n) AS ok
FROM expected e
LEFT JOIN b ON b.w = e.week_no
LEFT JOIN s ON s.w = e.week_no
LEFT JOIN q ON q.w = e.week_no
LEFT JOIN g ON g.w = e.week_no
ORDER BY e.week_no;

-- 3) Doanh thu tuần ở silver và gold (tuần 60 phải là 90986.99)
SELECT 'silver' AS lop, CAST(week_no AS integer) AS week_no, round(sum(sales_value), 2) AS doanh_thu
FROM lake.silver.transactions WHERE CAST(week_no AS integer) BETWEEN 60 AND 62 GROUP BY 2
UNION ALL
SELECT 'gold', CAST(week_no AS integer), round(sum(sales_value), 2)
FROM lake.gold.fact_sales WHERE CAST(week_no AS integer) BETWEEN 60 AND 62 GROUP BY 2
ORDER BY week_no, lop;

-- 4) Số dòng các bảng tham chiếu (nạp lại toàn bộ mỗi lần chạy)
SELECT 'bronze.product' AS tbl, count(*) AS n FROM lake.bronze.product
UNION ALL SELECT 'bronze.hh_demographic', count(*) FROM lake.bronze.hh_demographic
UNION ALL SELECT 'bronze.campaign_desc', count(*) FROM lake.bronze.campaign_desc
UNION ALL SELECT 'bronze.campaign_table', count(*) FROM lake.bronze.campaign_table
UNION ALL SELECT 'bronze.coupon', count(*) FROM lake.bronze.coupon
UNION ALL SELECT 'bronze.coupon_redempt', count(*) FROM lake.bronze.coupon_redempt
UNION ALL SELECT 'silver.products', count(*) FROM lake.silver.products
UNION ALL SELECT 'silver.households', count(*) FROM lake.silver.households
UNION ALL SELECT 'silver.campaigns', count(*) FROM lake.silver.campaigns
UNION ALL SELECT 'silver.campaign_households', count(*) FROM lake.silver.campaign_households
UNION ALL SELECT 'silver.coupons', count(*) FROM lake.silver.coupons
UNION ALL SELECT 'silver.coupon_redemptions', count(*) FROM lake.silver.coupon_redemptions
ORDER BY tbl;
-- Kỳ vọng bronze: product 92353, hh_demographic 801, campaign_desc 30,
-- campaign_table 7208, coupon 124548, coupon_redempt 2318.
-- silver.coupons = 124548 - 5164 = 119384 (bỏ dòng trùng hoàn toàn).

-- 5) causal_data theo tuần ở bronze, silver, quarantine (đợt mở rộng, chạy được khi TV2 đã tạo 3 bảng causal)
--    Mỗi tuần: bronze = silver + quarantine + dòng bị gộp (khoá trùng gộp bằng max).
--    Chỉ có tuần 9-101; tuần khác không có dòng nào là bình thường.
WITH expected (week_no, bronze, silver, quarantine, gop) AS (
    VALUES (60, 373797, 373701, 0, 96), (61, 420657, 420117, 0, 540), (62, 355562, 355461, 0, 101)
),
b AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.bronze.causal GROUP BY 1),
s AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.silver.causal GROUP BY 1),
q AS (SELECT CAST(week_no AS integer) w, count(*) n FROM lake.silver.causal_quarantine GROUP BY 1),
weeks AS (SELECT w FROM b UNION SELECT w FROM s UNION SELECT week_no FROM expected)
SELECT weeks.w AS week_no,
       b.n AS bronze, s.n AS silver, coalesce(q.n, 0) AS quarantine,
       b.n - s.n - coalesce(q.n, 0) AS dong_bi_gop,
       e.bronze AS bronze_dap_an, e.silver AS silver_dap_an,
       CASE WHEN e.week_no IS NULL THEN NULL
            ELSE (b.n = e.bronze AND s.n = e.silver AND coalesce(q.n, 0) = e.quarantine
                  AND b.n - s.n - coalesce(q.n, 0) = e.gop) END AS ok
FROM weeks
LEFT JOIN b ON b.w = weeks.w
LEFT JOIN s ON s.w = weeks.w
LEFT JOIN q ON q.w = weeks.w
LEFT JOIN expected e ON e.week_no = weeks.w
ORDER BY week_no;

-- 6) silver.causal: khoá (product_id, store_id, week_no) không được trùng (kỳ vọng 0 dòng)
SELECT product_id, store_id, week_no, count(*) AS so_dong
FROM lake.silver.causal
GROUP BY 1, 2, 3
HAVING count(*) > 1
LIMIT 20;
