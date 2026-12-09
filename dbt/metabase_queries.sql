-- 4 cau SQL doi chieu tren Trino (catalog: lake, schema: gold) cho 4 bieu do Metabase (TV3).
-- Chay thu trong Trino CLI:
--   docker exec -it cap-trino trino --catalog lake --schema gold

-- 1. Bieu do 1: Doanh thu theo tuan (tuan 60 phai bang 90986.99)
SELECT
    week_no,
    ROUND(SUM(total_sales_value), 2) AS revenue
FROM lake.gold.mart_weekly_sales
GROUP BY week_no
ORDER BY week_no;

-- 2. Bieu do 2: Top 10 nganh hang theo doanh thu
SELECT
    department,
    ROUND(SUM(total_sales_value), 2) AS revenue,
    SUM(total_quantity) AS total_quantity
FROM lake.gold.mart_weekly_sales
GROUP BY department
ORDER BY revenue DESC
LIMIT 10;

-- 3. Bieu do 3: So ho mua theo tuan
SELECT
    week_no,
    COUNT(DISTINCT household_key) AS active_households,
    ROUND(AVG(total_sales_value), 2) AS avg_spend_per_household
FROM lake.gold.mart_household_spend
GROUP BY week_no
ORDER BY week_no;

-- 4. Bieu do 4: Ty le ho dung coupon theo loai chien dich
SELECT
    campaign_type,
    campaign_count,
    households_received,
    households_redeemed,
    coupon_redemption_count,
    ROUND(100e0 * household_redemption_rate, 2) AS redemption_rate_pct
FROM lake.gold.mart_campaign_coupon
ORDER BY campaign_type;
