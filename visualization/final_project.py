#!/usr/bin/env python3
# final_project.py (RUN DI HOST)
# - Spark read dari HDFS
# - Output agregasi ditulis ke LOCAL FS container (/data/output) agar tidak kena HDFS SafeMode
# - Plotting di HOST (matplotlib)

import os
import sys
import glob
import shutil
import subprocess

# =========================
# KONFIG
# =========================
HDFS_INPUT = "hdfs://namenode:8020/data_uas/store_data.csv"

HOST_DATA_DIR = os.path.abspath("./spark")
HOST_OUT_DIR = os.path.join(HOST_DATA_DIR, "output")

SPARK_MASTER_CONTAINER = "spark-master"
SPARK_SUBMIT = "/spark/bin/spark-submit"
HADOOP_CONF_DIR = "/etc/hadoop/conf"

SPARK_JOB_FILENAME = "_spark_job_no_plot.py"

# =========================
# SPARK JOB (NO MATPLOTLIB)
# OUTPUT DITULIS KE LOCAL FS: file:///data/output/...
# =========================
SPARK_JOB_CODE = r'''
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, to_timestamp, date_format

HDFS_INPUT = "%s"

# Local FS path (container) -> muncul di host karena /data termount
OUT_BASE_LOCAL = "file:///data/output"

spark = SparkSession.builder \
    .appName("FinalProject-OnlineRetail-LocalWrite") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

print(">>> Membaca data dari HDFS:", HDFS_INPUT)

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(HDFS_INPUT)

print(">>> Schema awal:")
df.printSchema()

# =========================
# CLEANING
# =========================
df_clean = df.filter(
    col("Description").isNotNull() &
    col("Country").isNotNull() &
    col("InvoiceDate").isNotNull()
)

df_clean = df_clean.filter((col("Quantity") > 0) & (col("Price") > 0))

# Format umum dataset Online Retail: 12/1/09 7:45  => M/d/yy H:mm
df_clean = df_clean.withColumn("InvoiceTS", to_timestamp(col("InvoiceDate"), "M/d/yy H:mm"))
df_clean = df_clean.filter(col("InvoiceTS").isNotNull())

# =========================
# TRANSFORM: omzet
# =========================
df_feat = df_clean.withColumn("TotalBelanja", col("Quantity") * col("Price"))

# =========================
# A) TOP 5 NEGARA (tulis ke local fs)
# =========================
df_top_country = df_feat.groupBy("Country") \
    .agg(spark_sum("TotalBelanja").alias("TotalOmzet")) \
    .orderBy(col("TotalOmzet").desc()) \
    .limit(5)

top_country_dir = OUT_BASE_LOCAL + "/top_negara_csv"
df_top_country.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", "true") \
    .csv(top_country_dir)

print(">>> Tersimpan (LOCAL):", top_country_dir)

# =========================
# B) TREN BULANAN (tulis ke local fs)
# =========================
df_trend = df_feat.withColumn("Bulan", date_format(col("InvoiceTS"), "yyyy-MM")) \
    .groupBy("Bulan") \
    .agg(spark_sum("TotalBelanja").alias("TotalOmzet")) \
    .orderBy("Bulan")

trend_dir = OUT_BASE_LOCAL + "/tren_bulanan_csv"
df_trend.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", "true") \
    .csv(trend_dir)

print(">>> Tersimpan (LOCAL):", trend_dir)

spark.stop()
print(">>> Spark job selesai.")
''' % (HDFS_INPUT.replace('"', '\\"'))


def run_capture(cmd):
    print("\n$ " + " ".join(cmd))
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    return p.returncode, p.stdout


def ensure_dirs():
    if not os.path.isdir(HOST_DATA_DIR):
        raise SystemExit("ERROR: HOST_DATA_DIR tidak ketemu: %s" % HOST_DATA_DIR)
    os.makedirs(HOST_OUT_DIR, exist_ok=True)


def write_spark_job():
    path = os.path.join(HOST_DATA_DIR, SPARK_JOB_FILENAME)
    with open(path, "w", encoding="utf-8") as f:
        f.write(SPARK_JOB_CODE)
    print(">>> Spark job ditulis ke:", path)
    return path


def docker_spark_submit(job_path_host):
    job_path_container = "/data/" + os.path.basename(job_path_host)
    cmd = [
        "docker", "exec", "-i", SPARK_MASTER_CONTAINER, "bash", "-lc",
        "export HADOOP_CONF_DIR=%s; %s %s" % (HADOOP_CONF_DIR, SPARK_SUBMIT, job_path_container)
    ]
    code, out = run_capture(cmd)
    print(out)
    if code != 0:
        raise SystemExit("ERROR: spark-submit gagal. Lihat log di atas.")


def find_part_csv(folder):
    pattern = os.path.join(folder, "**", "part-*.csv")
    parts = glob.glob(pattern, recursive=True)
    if not parts:
        return None
    return sorted(parts)[0]


def export_single_csv(from_folder, to_csv_path):
    part = find_part_csv(from_folder)
    if not part:
        raise SystemExit("ERROR: part CSV tidak ditemukan di: %s" % from_folder)
    shutil.copyfile(part, to_csv_path)
    print(">>> CSV final dibuat:", to_csv_path, "(source:", part, ")")


def plot_on_host(top_csv, trend_csv):
    try:
        import pandas as pd
        import matplotlib.pyplot as plt
    except Exception as e:
        raise SystemExit(
            "ERROR: Host belum punya pandas/matplotlib.\n"
            "Install:\n"
            "  pip install pandas matplotlib\n\n"
            "Detail: %s" % str(e)
        )

    df_top = pd.read_csv(top_csv)
    if "TotalOmzet" in df_top.columns:
        df_top = df_top.sort_values("TotalOmzet", ascending=False)

    plt.figure(figsize=(10, 6))
    plt.bar(df_top["Country"], df_top["TotalOmzet"])
    plt.title("Top 5 Negara Berdasarkan Total Omzet")
    plt.xlabel("Negara")
    plt.ylabel("Total Omzet")
    plt.xticks(rotation=45)
    plt.tight_layout()
    out1 = os.path.join(HOST_OUT_DIR, "grafik_top_negara.png")
    plt.savefig(out1)
    plt.close()
    print(">>> Grafik tersimpan:", out1)

    df_tr = pd.read_csv(trend_csv)
    if "Bulan" in df_tr.columns:
        df_tr = df_tr.sort_values("Bulan")

    plt.figure(figsize=(12, 6))
    plt.plot(df_tr["Bulan"], df_tr["TotalOmzet"], marker="o")
    plt.title("Tren Penjualan Bulanan")
    plt.xlabel("Bulan")
    plt.ylabel("Total Omzet")
    plt.xticks(rotation=45)
    plt.grid(True)
    plt.tight_layout()
    out2 = os.path.join(HOST_OUT_DIR, "grafik_tren_bulanan.png")
    plt.savefig(out2)
    plt.close()
    print(">>> Grafik tersimpan:", out2)


def main():
    ensure_dirs()

    # (Opsional) bersihkan output lama di host agar tidak bingung
    # Tidak wajib, tapi membantu
    # shutil.rmtree(os.path.join(HOST_OUT_DIR, "top_negara_csv"), ignore_errors=True)
    # shutil.rmtree(os.path.join(HOST_OUT_DIR, "tren_bulanan_csv"), ignore_errors=True)

    job = write_spark_job()
    docker_spark_submit(job)

    top_folder = os.path.join(HOST_OUT_DIR, "top_negara_csv")
    trend_folder = os.path.join(HOST_OUT_DIR, "tren_bulanan_csv")

    top_csv = os.path.join(HOST_OUT_DIR, "top_negara.csv")
    trend_csv = os.path.join(HOST_OUT_DIR, "tren_bulanan.csv")

    export_single_csv(top_folder, top_csv)
    export_single_csv(trend_folder, trend_csv)

    plot_on_host(top_csv, trend_csv)

    print("\n>>> SELESAI. Output ada di:", HOST_OUT_DIR)
    print(">>> - top_negara.csv")
    print(">>> - tren_bulanan.csv")
    print(">>> - grafik_top_negara.png")
    print(">>> - grafik_tren_bulanan.png")


if __name__ == "__main__":
    main()
