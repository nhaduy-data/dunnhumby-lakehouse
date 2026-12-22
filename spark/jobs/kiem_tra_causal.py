import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import get_spark

spark = get_spark("tv2-kiem-tra-causal")
spark.sql("""
    SELECT b.week_no, b.n AS bronze, s.n AS silver, coalesce(q.n, 0) AS quarantine,
           b.n - s.n - coalesce(q.n, 0) AS dong_bi_gop
    FROM (SELECT week_no, count(*) AS n FROM lake.bronze.causal GROUP BY week_no) b
    LEFT JOIN (SELECT week_no, count(*) AS n FROM lake.silver.causal GROUP BY week_no) s
           ON b.week_no = s.week_no
    LEFT JOIN (SELECT week_no, count(*) AS n FROM lake.silver.causal_quarantine GROUP BY week_no) q
           ON b.week_no = q.week_no
    ORDER BY b.week_no
""").show()