from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, to_timestamp, date_format, desc, row_number
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("UAS-Retail-Pipeline").getOrCreate()

# 1) Baca dari HDFS (INI bukti integrasi UAS)
path = "hdfs://namenode:8020/data_uas/store_data.csv"
df = spark.read.option("header","true").option("inferSchema","true").csv(path)

# 2) Cleaning (hapus retur/invalid)
df_clean = df.filter((col("Quantity") > 0) & (col("Price") > 0) & col("Description").isNotNull() & col("Country").isNotNull())

# 3) Kolom turunan (TotalBelanja)
df_feat = df_clean.withColumn("TotalBelanja", col("Quantity") * col("Price"))

# ========= INSIGHT 1: Produk terlaris (berdasarkan jumlah unit) =========
top_produk = (df_feat.groupBy("Description")
              .agg(spark_sum("Quantity").alias("TotalUnit"))
              .orderBy(desc("TotalUnit"))
              .limit(10))

# ========= INSIGHT 2: Daerah paling konsumtif (omzet tertinggi) =========
top_daerah = (df_feat.groupBy("Country")
              .agg(spark_sum("TotalBelanja").alias("TotalOmzet"))
              .orderBy(desc("TotalOmzet"))
              .limit(10))

# ========= INSIGHT 3: Produk andalan tiap daerah (WINDOW FUNCTION) =========
df_produk_daerah = (df_feat.groupBy("Country","Description")
                    .agg(spark_sum("TotalBelanja").alias("OmzetProduk")))

w = Window.partitionBy("Country").orderBy(desc("OmzetProduk"))
produk_andalan = (df_produk_daerah
                  .withColumn("rank", row_number().over(w))
                  .filter(col("rank") == 1)
                  .drop("rank")
                  .orderBy(desc("OmzetProduk")))

# ========= INSIGHT 4: Kapan ada lonjakan pembelian (tren bulanan) =========
# Format tanggal terlihat seperti "12/1/09 7:45" -> ini pola M/d/yy H:mm
df_time = df_feat.withColumn("ts", to_timestamp(col("InvoiceDate"), "M/d/yy H:mm"))
df_time_valid = df_time.filter(col("ts").isNotNull())

tren_bulanan = (df_time_valid
                .withColumn("bulan", date_format(col("ts"), "yyyy-MM"))
                .groupBy("bulan")
                .agg(spark_sum("TotalBelanja").alias("TotalOmzet"))
                .orderBy("bulan"))

# ===== Output ke console (bukti running) =====
print("=== TOP 10 PRODUK TERLARIS (UNIT) ===")
top_produk.show(truncate=False)

print("=== TOP 10 DAERAH PALING KONSUMTIF (OMZET) ===")
top_daerah.show(truncate=False)

print("=== PRODUK ANDALAN TIAP DAERAH (TOP 1 per Country) ===")
produk_andalan.show(30, truncate=False)

print("=== TREN BULANAN (OMZET) ===")
tren_bulanan.show(50, truncate=False)

# ===== Simpan output untuk visualisasi (ke volume /data) =====
out_base = "file:/data/output_uas"
top_produk.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{out_base}/top_produk")
top_daerah.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{out_base}/top_daerah")
produk_andalan.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{out_base}/produk_andalan")
tren_bulanan.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{out_base}/tren_bulanan")

spark.stop()
