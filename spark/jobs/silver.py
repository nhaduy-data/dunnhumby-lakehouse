import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import get_spark
from pyspark.sql import functions as F
SILVER_REFERENCE = {
    "products": """
        SELECT try_cast(product_id AS BIGINT)  AS product_id,
               try_cast(manufacturer AS INT)   AS manufacturer,
               coalesce(nullif(trim(department), ''), 'UNKNOWN') AS department,
               trim(brand)                     AS brand,
               trim(commodity_desc)            AS commodity_desc,
               trim(sub_commodity_desc)        AS sub_commodity_desc,
               nullif(trim(curr_size_of_product), '') AS curr_size_of_product
        FROM lake.bronze.product""",
    "households": """
        SELECT try_cast(household_key AS BIGINT) AS household_key,
               classification_1, classification_2, classification_3,
               classification_4, classification_5,
               homeowner_desc, kid_category_desc
        FROM lake.bronze.hh_demographic""",
    "campaigns": """
        SELECT try_cast(campaign AS INT)  AS campaign,
               description,
               try_cast(start_day AS INT) AS start_day,
               try_cast(end_day AS INT)   AS end_day
        FROM lake.bronze.campaign_desc""",
    "campaign_households": """
        SELECT try_cast(household_key AS BIGINT) AS household_key,
               try_cast(campaign AS INT)         AS campaign,
               description
        FROM lake.bronze.campaign_table""",
    "coupons": """
        SELECT DISTINCT try_cast(coupon_upc AS BIGINT) AS coupon_upc,
                        try_cast(product_id AS BIGINT) AS product_id,
                        try_cast(campaign AS INT)      AS campaign
        FROM lake.bronze.coupon""",
    "coupon_redemptions": """
        SELECT try_cast(household_key AS BIGINT) AS household_key,
               try_cast(`day` AS INT)            AS `day`,
               try_cast(coupon_upc AS BIGINT)    AS coupon_upc,
               try_cast(campaign AS INT)         AS campaign
        FROM lake.bronze.coupon_redempt""",
}


def silver_reference(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    counts = {}
    for t, sql in SILVER_REFERENCE.items():
        spark.sql(f"CREATE OR REPLACE TABLE lake.silver.{t} USING iceberg AS {sql}")
        counts[t] = spark.table(f"lake.silver.{t}").count()
    return counts

def silver_transactions(spark, week):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    # 1. Gắn lý do lỗi cho từng dòng của tuần này (NULL = không lỗi)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW tx_checked AS
        SELECT *,
          CASE
            WHEN try_cast(basket_id AS BIGINT) IS NULL
              OR try_cast(product_id AS BIGINT) IS NULL
              OR try_cast(household_key AS BIGINT) IS NULL
              OR try_cast(store_id AS INT) IS NULL
              OR try_cast(`day` AS INT) IS NULL
              OR try_cast(quantity AS INT) IS NULL
              OR try_cast(sales_value AS DOUBLE) IS NULL
              OR try_cast(retail_disc AS DOUBLE) IS NULL
              OR try_cast(coupon_disc AS DOUBLE) IS NULL
              OR try_cast(coupon_match_disc AS DOUBLE) IS NULL
              THEN 'thiếu cột bắt buộc hoặc sai kiểu'
            WHEN try_cast(retail_disc AS DOUBLE) > 0
              THEN 'retail_disc dương'
          END AS ly_do
        FROM lake.bronze.transactions
        WHERE week_no = {week}
    """)

    # 2. Quarantine: xoá dòng lỗi cũ của tuần này rồi ghi dòng lỗi mới
    q = "lake.silver.transactions_quarantine"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {q} USING iceberg PARTITIONED BY (week_no) "
              f"AS SELECT * FROM tx_checked WHERE 1 = 0")
    spark.sql(f"DELETE FROM {q} WHERE week_no = {week}")
    spark.sql(f"INSERT INTO {q} SELECT * FROM tx_checked WHERE ly_do IS NOT NULL")

    # 3. Dòng hợp lệ, đổi sang đúng kiểu
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW tx_clean AS
        SELECT CAST(basket_id AS BIGINT)         AS basket_id,
               CAST(product_id AS BIGINT)        AS product_id,
               CAST(household_key AS BIGINT)     AS household_key,
               CAST(store_id AS INT)             AS store_id,
               CAST(`day` AS INT)                AS `day`,
               week_no,
               lpad(trans_time, 4, '0')          AS trans_time,
               CAST(quantity AS INT)             AS quantity,
               CAST(sales_value AS DOUBLE)       AS sales_value,
               CAST(retail_disc AS DOUBLE)       AS retail_disc,
               CAST(coupon_disc AS DOUBLE)       AS coupon_disc,
               CAST(coupon_match_disc AS DOUBLE) AS coupon_match_disc,
               ingested_at
        FROM tx_checked
        WHERE ly_do IS NULL
    """)

    # 4. Ghi vào silver bằng MERGE
    t = "lake.silver.transactions"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t} USING iceberg PARTITIONED BY (week_no) "
              f"AS SELECT * FROM tx_clean WHERE 1 = 0")
    spark.sql(f"""
        MERGE INTO {t} t
        USING tx_clean s
        ON t.basket_id = s.basket_id AND t.product_id = s.product_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.week_no = {week} THEN DELETE
    """)

    n_silver = spark.sql(f"SELECT count(*) FROM {t} WHERE week_no = {week}").collect()[0][0]
    n_quar = spark.sql(f"SELECT count(*) FROM {q} WHERE week_no = {week}").collect()[0][0]
    return {"transactions": n_silver, "quarantine": n_quar}


DISPLAY_CODES = "('0','1','2','3','4','5','6','7','9','A')"
MAILER_CODES = "('0','A','C','D','F','H','J','L','P','X','Z')"


def silver_causal(spark, week):
    if not spark.catalog.tableExists("lake.bronze.causal"):
        return {"causal": 0, "causal_quarantine": 0}
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    # 1. Gắn lý do lỗi cho từng dòng của tuần này (NULL = không lỗi)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW causal_checked AS
        SELECT *,
          CASE
            WHEN try_cast(product_id AS BIGINT) IS NULL
              OR try_cast(store_id AS INT) IS NULL
              THEN 'thiếu cột bắt buộc hoặc sai kiểu'
            WHEN display IS NULL OR display NOT IN {DISPLAY_CODES}
              THEN 'mã display lạ'
            WHEN mailer IS NULL OR mailer NOT IN {MAILER_CODES}
              THEN 'mã mailer lạ'
          END AS ly_do
        FROM lake.bronze.causal
        WHERE week_no = {week}
    """)

    # 2. Quarantine: xoá dòng lỗi cũ của tuần này rồi ghi dòng lỗi mới
    q = "lake.silver.causal_quarantine"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {q} USING iceberg PARTITIONED BY (week_no) "
              f"AS SELECT * FROM causal_checked WHERE 1 = 0")
    spark.sql(f"DELETE FROM {q} WHERE week_no = {week}")
    spark.sql(f"INSERT INTO {q} SELECT * FROM causal_checked WHERE ly_do IS NOT NULL")

    # 3. Dòng sạch: đổi kiểu và gộp các dòng trùng khoá
    clean = spark.sql("""
        SELECT CAST(product_id AS BIGINT) AS product_id,
               CAST(store_id AS INT)      AS store_id,
               week_no,
               max(display)               AS display,
               max(mailer)                AS mailer,
               max(display) <> '0'        AS on_display,
               max(mailer) <> '0'         AS in_mailer
        FROM causal_checked
        WHERE ly_do IS NULL
        GROUP BY 1, 2, 3
    """)

    # 4. Ghi đè đúng ngăn tuần này
    t = "lake.silver.causal"
    if spark.catalog.tableExists(t):
        clean.writeTo(t).overwritePartitions()
    else:
        clean.writeTo(t).using("iceberg").partitionedBy(F.col("week_no")).create()

    n = spark.sql(f"SELECT count(*) FROM {t} WHERE week_no = {week}").collect()[0][0]
    nq = spark.sql(f"SELECT count(*) FROM {q} WHERE week_no = {week}").collect()[0][0]
    return {"causal": n, "causal_quarantine": nq}

def run(spark, week: int) -> dict:
    out = silver_reference(spark)
    out.update(silver_transactions(spark, week))
    out.update(silver_causal(spark, week))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--week", type=int, required=True)
    print(run(get_spark("tv2-silver"), ap.parse_args().week))