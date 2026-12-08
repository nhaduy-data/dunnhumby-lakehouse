import os
from pyspark.sql import SparkSession

LANDING_DIR = os.environ.get("LANDING_DIR", "/data/landing")
REFERENCE_TABLES = ["product", "hh_demographic", "campaign_desc",
                    "campaign_table", "coupon", "coupon_redempt"]

def get_spark(app: str) -> SparkSession:
    remote = os.environ.get("SPARK_REMOTE", "sc://localhost:15002")
    return SparkSession.builder.remote(remote).appName(app).getOrCreate()