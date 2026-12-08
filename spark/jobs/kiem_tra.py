import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import get_spark

spark = get_spark("tv2-kiem-tra")
spark.sql("""
    SELECT b.week_no, b.bronze, s.silver,
           coalesce(q.quarantine, 0) AS quarantine,
           s.doanh_thu
    FROM (SELECT week_no, count(*) AS bronze
          FROM lake.bronze.transactions GROUP BY week_no) b
    LEFT JOIN (SELECT week_no, count(*) AS silver,
                      round(sum(sales_value), 2) AS doanh_thu
               FROM lake.silver.transactions GROUP BY week_no) s
           ON b.week_no = s.week_no
    LEFT JOIN (SELECT week_no, count(*) AS quarantine
               FROM lake.silver.transactions_quarantine GROUP BY week_no) q
           ON b.week_no = q.week_no
    ORDER BY b.week_no
""").show()