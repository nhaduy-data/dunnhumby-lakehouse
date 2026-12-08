import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pyspark.sql import functions as F
from common import LANDING_DIR, REFERENCE_TABLES, get_spark


def bronze_transactions(spark, week):
    table = "lake.bronze.transactions"
    path = f"{LANDING_DIR}/transactions/week_{week:03d}.csv"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")

    raw = spark.read.option("header", True).csv(path)
    df = (raw.toDF(*[c.lower() for c in raw.columns])
             .withColumn("week_no", F.expr("try_cast(week_no AS INT)"))
             .withColumn("source_file", F.lit(path))
             .withColumn("ingested_at", F.current_timestamp()))

    if spark.catalog.tableExists(table):
        df.writeTo(table).overwritePartitions()
    else:
        df.writeTo(table).using("iceberg").partitionedBy(F.col("week_no")).create()

    return spark.sql(f"SELECT count(*) FROM {table} WHERE week_no = {week}").collect()[0][0]

def bronze_reference(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    counts = {}
    for name in REFERENCE_TABLES:
        path = f"{LANDING_DIR}/reference/{name}.csv"
        raw = spark.read.option("header", True).csv(path)
        df = (raw.toDF(*[c.lower() for c in raw.columns])
                 .withColumn("source_file", F.lit(path))
                 .withColumn("ingested_at", F.current_timestamp()))
        df.writeTo(f"lake.bronze.{name}").using("iceberg").createOrReplace()
        counts[name] = spark.table(f"lake.bronze.{name}").count()
    return counts

def run(spark, week: int) -> dict:
    out = bronze_reference(spark)
    out["transactions"] = bronze_transactions(spark, week)
    return out

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--week", type=int, required=True)
    print(run(get_spark("tv2-bronze"), ap.parse_args().week))