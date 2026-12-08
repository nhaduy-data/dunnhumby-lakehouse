from pyspark.sql import SparkSession


spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.sql("SHOW NAMESPACES IN lake").show()

duong_dan = "/data/landing/transactions/week_060.csv"
df = spark.read.option("header",True).csv(duong_dan)
print("So dong tuan 60: ",df.count())
