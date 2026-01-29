import glob
import pandas as pd
import matplotlib.pyplot as plt

def read_single_csv(folder: str) -> pd.DataFrame:
    files = glob.glob(f"{folder}/part-*.csv")
    if not files:
        raise FileNotFoundError(f"Tidak ada part-*.csv di {folder}")
    return pd.read_csv(files[0])

base = "spark/output_uas"

# 1) Top produk terlaris
top_produk = read_single_csv(f"{base}/top_produk")
# 2) Top daerah konsumtif
top_daerah = read_single_csv(f"{base}/top_daerah")
# 3) Tren bulanan
tren_bulanan = read_single_csv(f"{base}/tren_bulanan")

# =========================
# GRAFIK 1: Top 10 Produk Terlaris (Unit)
# =========================
plt.figure(figsize=(12, 6))
plt.bar(top_produk["Description"], top_produk["TotalUnit"])
plt.title("Top 10 Produk Terlaris (Berdasarkan Total Unit)")
plt.xlabel("Produk")
plt.ylabel("Total Unit Terjual")
plt.xticks(rotation=75, ha="right")
plt.tight_layout()
plt.savefig("grafik_top_produk.png")
plt.show()

# =========================
# GRAFIK 2: Top 10 Daerah Paling Konsumtif (Omzet)
# =========================
plt.figure(figsize=(10, 6))
plt.bar(top_daerah["Country"], top_daerah["TotalOmzet"])
plt.title("Top 10 Daerah Paling Konsumtif (Berdasarkan Total Omzet)")
plt.xlabel("Daerah (Country)")
plt.ylabel("Total Omzet")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.savefig("grafik_top_daerah.png")
plt.show()

# =========================
# GRAFIK 3: Tren Omzet Bulanan (Lonjakan Pembelian)
# =========================
plt.figure(figsize=(12, 6))
plt.plot(tren_bulanan["bulan"], tren_bulanan["TotalOmzet"], marker="o")
plt.title("Tren Omzet Bulanan (Deteksi Lonjakan Pembelian)")
plt.xlabel("Bulan")
plt.ylabel("Total Omzet")
plt.xticks(rotation=45, ha="right")
plt.grid(True)
plt.tight_layout()
plt.savefig("grafik_tren_bulanan.png")
plt.show()

print("Selesai. File grafik tersimpan:")
print("- grafik_top_produk.png")
print("- grafik_top_daerah.png")
print("- grafik_tren_bulanan.png")
