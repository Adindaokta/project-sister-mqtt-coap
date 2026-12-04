# client/calculate_summary.py
import os
import pandas as pd

def summarize_metric(csv_path, col_candidates, label, unit=""):
    if not os.path.exists(csv_path):
        print(f"  - {label:<24}: [File tidak ditemukan: {csv_path}]")
        return

    df = pd.read_csv(csv_path)
    if df.empty:
        print(f"  - {label:<24}: [Data kosong]")
        return

    target_col = next((c for c in col_candidates if c in df.columns), None)
    if target_col is None:
        print(f"  - {label:<24}: [Kolom tidak ditemukan. Kolom tersedia: {list(df.columns)}]")
        return

    series = pd.to_numeric(df[target_col], errors="coerce").dropna()
    mean_val = series.mean()
    min_val = series.min()
    max_val = series.max()
    std_val = series.std()

    print(
        f"  - {label:<24}: Rerata = {mean_val:.4f} {unit} "
        f"(Min: {min_val:.4f}, Maks: {max_val:.4f}, Std: {std_val:.4f}, N={len(series)})"
    )

def analyze_scenario(folder_name, scenario_label):
    print(f"\n==========================================")
    print(f"REKAPITULASI {scenario_label} ({folder_name})")
    print(f"==========================================")

    if not os.path.exists(folder_name):
        print(f"Folder '{folder_name}' tidak ditemukan.")
        return

    summarize_metric(
        os.path.join(folder_name, "coap_get_recv.csv"),
        ["e2e_delay"],
        "E2E Delay (MQTT->CoAP)",
        "detik"
    )
    summarize_metric(
        os.path.join(folder_name, "mqtt_sub_recv.csv"),
        ["e2e_delay"],
        "E2E Delay (CoAP->MQTT)",
        "detik"
    )

    res_file = os.path.join(folder_name, "resource_usage.csv")
    if not os.path.exists(res_file):
        res_file = os.path.join(folder_name, "system_metrics.csv")

    summarize_metric(
        res_file,
        ["cpu_percent", "cpu", "cpu_usage"],
        "Penggunaan CPU",
        "%"
    )
    summarize_metric(
        res_file,
        ["ram_mb", "memory_mb", "rss_mb", "ram_usage_mb", "ram_percent", "memory_percent"],
        "Penggunaan RAM",
        "MB / %"
    )

if __name__ == "__main__":
    analyze_scenario("Hasil_R1", "SKENARIO R1 (10 msg/s)")
    analyze_scenario("Hasil_R2", "SKENARIO R2 (20 msg/s)")