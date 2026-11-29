from collections import defaultdict
import csv
from datetime import datetime
import json
import os
import time
from kafka import KafkaConsumer


def run_dwh_analytics(max_messages=2000, timeout_sec=15):
  print("🔌 Підключення Analytics Consumer (Підваріант B: Data Warehouse Batch)...")
  consumer = KafkaConsumer(
      "smart-grid-main",
      bootstrap_servers=["localhost:9092"],
      auto_offset_reset="earliest",
      group_id=f"dwh-batch-etl-{int(time.time())}",
      value_deserializer=lambda b: json.loads(b.decode("utf-8")),
      fetch_min_bytes=65536,  # Великі пакети для DWH
      fetch_max_wait_ms=500,
      max_poll_records=2000,
      consumer_timeout_ms=timeout_sec * 1000,
  )

  # Агрегатори за (tariff_zone, hour)
  hourly_stats = defaultdict(
      lambda: {"count": 0, "sum_kw": 0.0, "max_kw": 0.0, "sum_pf": 0.0, "sum_v": 0.0}
  )
  zone_totals = defaultdict(lambda: {"count": 0, "sum_kw": 0.0, "sum_pf": 0.0})

  processed = 0
  for msg in consumer:
    data = msg.value
    if not isinstance(data, dict) or "power_output" not in data:
      continue

    zone = str(data.get("tariff_zone", "day"))
    power = float(data.get("power_output", 0.0))
    pf = float(data.get("power_factor", 0.9))
    voltage = float(data.get("voltage", 220.0))
    ts_str = data.get("timestamp", datetime.now().isoformat())

    try:
      hour = datetime.fromisoformat(ts_str.replace("Z", "+00:00")).hour
    except ValueError:
      hour = datetime.now().hour

    bucket = hourly_stats[(zone, hour)]
    bucket["count"] += 1
    bucket["sum_kw"] += power
    bucket["max_kw"] = max(bucket["max_kw"], power)
    bucket["sum_pf"] += pf
    bucket["sum_v"] += voltage

    zone_totals[zone]["count"] += 1
    zone_totals[zone]["sum_kw"] += power
    zone_totals[zone]["sum_pf"] += pf

    processed += 1
    if processed >= max_messages:
      break

  consumer.close()

  if processed == 0:
    print("⚠️ У топіку smart-grid-main немає даних. Спочатку запустіть simple_producer.py або smart_grid_producer.py.")
    return

  os.makedirs("data", exist_ok=True)
  csv_path = os.path.join("data", "dwh_hourly_aggregates.csv")
  json_path = os.path.join("data", "dwh_summary_report.json")

  # Збереження у CSV для Data Warehouse
  rows = []
  with open(csv_path, mode="w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow([
        "tariff_zone",
        "hour_of_day",
        "readings_count",
        "total_energy_kwh",
        "avg_power_kw",
        "peak_power_kw",
        "avg_power_factor",
        "avg_voltage_v",
    ])
    for (zone, hour), st in sorted(hourly_stats.items()):
      cnt = st["count"]
      row = {
          "tariff_zone": zone,
          "hour_of_day": hour,
          "readings_count": cnt,
          "total_energy_kwh": round(st["sum_kw"] * 0.25, 3),  # 15-хв інтервал
          "avg_power_kw": round(st["sum_kw"] / cnt, 3),
          "peak_power_kw": round(st["max_kw"], 3),
          "avg_power_factor": round(st["sum_pf"] / cnt, 3),
          "avg_voltage_v": round(st["sum_v"] / cnt, 2),
      }
      rows.append(row)
      writer.writerow(list(row.values()))

  # Виявлення пікового профілю навантаження та оцінка зберігання (Storage Cost Estimation)
  peak_bucket = max(rows, key=lambda r: r["avg_power_kw"])
  daily_msgs_5000_meters = 5000 * 4 * 24  # 480,000 пов./добу
  raw_mb_day = (daily_msgs_5000_meters * 256) / (1024 * 1024)
  zstd_mb_day = raw_mb_day * 0.37  # ~63% стискання ZSTD

  summary = {
      "processed_records": processed,
      "peak_load_pattern": peak_bucket,
      "tariff_zones_profile": {
          z: {
              "records": v["count"],
              "avg_power_kw": round(v["sum_kw"] / v["count"], 3),
              "avg_power_factor": round(v["sum_pf"] / v["count"], 3),
          }
          for z, v in zone_totals.items()
      },
      "storage_cost_estimation_lviv_5000_meters": {
          "daily_messages": daily_msgs_5000_meters,
          "raw_storage_mb_per_day": round(raw_mb_day, 2),
          "zstd_storage_mb_per_day": round(zstd_mb_day, 2),
          "annual_zstd_gb_single_replica": round((zstd_mb_day * 365) / 1024, 2),
          "recommended_kafka_retention_days": 7,
          "cold_archive_format": "Apache Parquet (Snappy/ZSTD) in S3/MinIO",
      },
  }

  with open(json_path, mode="w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

  print(f"\n📊 ПІДСУМОК DWH-АНАЛІТИКИ (оброблено {processed} записів):")
  for z, prof in summary["tariff_zones_profile"].items():
    print(
        f"   🔹 Зона {z.upper():<5}: записів={prof['records']}, сер. потужність="
        f"{prof['avg_power_kw']} кВт, сер. cos φ={prof['avg_power_factor']}"
    )
  print(
      f"   ⚡ Піковий патерн виявлено: зона {peak_bucket['tariff_zone'].upper()} "
      f"(год. {peak_bucket['hour_of_day']:02d}:00), сер. {peak_bucket['avg_power_kw']} кВт, "
      f"пік {peak_bucket['peak_power_kw']} кВт"
  )
  print(
      f"   💾 Оцінка сховища (5000 лічильників): {summary['storage_cost_estimation_lviv_5000_meters']['raw_storage_mb_per_day']} МБ/добу (RAW) "
      f"-> {summary['storage_cost_estimation_lviv_5000_meters']['zstd_storage_mb_per_day']} МБ/добу (ZSTD, економія 63%)"
  )
  print(f"Результати збережено у {csv_path} та {json_path}")


if __name__ == "__main__":
  run_dwh_analytics()