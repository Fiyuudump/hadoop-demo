from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("UAS-Test").getOrCreate()
path = "hdfs://namenode:8020/data_uas/store_data.csv"

df = spark.read.option("header", "true").option("inferSchema", "true").csv(path)
print("rows:", df.count())
df.show(5, truncate=False)
df.printSchema()

spark.stop()
