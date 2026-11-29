from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import random
import time
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
import os
import lz4.frame
import snappy
import zstandard as zstd

BOOTSTRAP_SERVERS = "localhost:9092"


def ensure_topics():
  """Перевіряє та створює необхідні топіки, якщо кластер перезапускався"""
  admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
  existing = set(admin.list_topics())

  required = {
      "smart-grid-batch-test": 6,
      "smart-comp-none": 6,
      "smart-comp-snappy": 6,
      "smart-comp-lz4": 6,
      "smart-comp-zstd": 6,
      "smart-part-6": 6,
      "smart-part-12": 12,
      "smart-part-24": 24,
  }

  to_create = [
      NewTopic(name=name, num_partitions=parts, replication_factor=1)
      for name, parts in required.items()
      if name not in existing
  ]
  if to_create:
    admin.create_topics(new_topics=to_create, validate_only=False)
    time.sleep(1.5)
  admin.close()


def generate_smart_meter_payload(meter_num: int) -> dict:
  """Генерує реалістичне 256-байтне JSON-повідомлення Варіанту 4"""
  return {
      "device_id": f"METER_LV_{meter_num:04d}",
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "power_output": round(random.uniform(0.5, 15.0), 2),
      "efficiency": round(random.uniform(95.0, 100.0), 2),
      "temperature": round(random.uniform(-5.0, 35.0), 1),
      "voltage": round(random.uniform(210.0, 240.0), 1),
      "current": round(random.uniform(2.0, 65.0), 2),
      "status": random.choices(
          ["active", "inactive", "error"], weights=[0.96, 0.03, 0.01]
      )[0],
      "location": {
          "lat": round(random.uniform(49.80, 49.90), 4),
          "lon": round(random.uniform(24.00, 24.10), 4),
      },
      "maintenance_hours": random.randint(6000, 12000),
      "power_factor": round(random.uniform(0.70, 1.00), 2),
      "frequency": round(random.uniform(49.80, 50.20), 2),
      "tariff_zone": random.choice(["day", "night", "peak"]),
      "reserved": "smart_grid_lviv_telemetry_pad_bytes_256",
  }


def get_topic_disk_bytes(admin: KafkaAdminClient, topic_name: str) -> int:
  """Отримує точний розмір лог-сегментів топіка безпосередньо з директорії логів Kafka"""
  log_dir = r"C:\tmp\kafka-logs"
  total_bytes = 0
  if os.path.exists(log_dir):
    for entry in os.scandir(log_dir):
      if entry.is_dir() and entry.name.startswith(f"{topic_name}-"):
        for f in os.scandir(entry.path):
          if f.name.endswith(".log"):
            total_bytes += f.stat().st_size
  return total_bytes


def experiment_1_batch_linger():
  print("\n" + "=" * 82)
  print("ЕКСПЕРИМЕНТ 1: МАТРИЦЯ BATCH.SIZE x LINGER.MS (9 ТЕСТІВ + 1MB ПІДВАРІАНТ B)")
  print("=" * 82)

  num_records = 5000
  payloads = [
      json.dumps(generate_smart_meter_payload(i % 5000 + 1)).encode("utf-8")
      for i in range(num_records)
  ]
  avg_msg_bytes = sum(len(p) for p in payloads) / num_records

  # 9 стандартних комбінацій + 10-та комбінація для Підваріанту B (1MB, 100ms)
  combinations = [
      (16384, 0),
      (16384, 10),
      (16384, 50),
      (65536, 0),
      (65536, 10),
      (65536, 50),
      (262144, 0),
      (262144, 10),
      (262144, 50),
      (1048576, 100),  # Підваріант B (Analytics focus: 1MB batch)
  ]

  print(
      f"{'Batch Size':<12} | {'Linger (ms)':<11} | {'Throughput (rec/s)':<18} |"
      f" {'MB/sec':<8} | {'Avg Latency (ms)':<16} | {'95th Lat (ms)':<13}"
  )
  print("-" * 88)

  for batch_size, linger_ms in combinations:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        batch_size=batch_size,
        linger_ms=linger_ms,
        acks=1,
    )
    latencies = []

    def on_success(start_t):
      latencies.append((time.perf_counter() - start_t) * 1000.0)

    t_start = time.perf_counter()
    for p in payloads:
      msg_t = time.perf_counter()
      producer.send("smart-grid-batch-test", value=p).add_callback(
          lambda _, st=msg_t: on_success(st)
      )
    producer.flush()
    elapsed = time.perf_counter() - t_start
    producer.close()

    throughput = num_records / elapsed
    mb_sec = (num_records * avg_msg_bytes) / (1024 * 1024 * elapsed)
    latencies.sort()
    avg_lat = sum(latencies) / len(latencies) if latencies else 0.0
    p95_lat = latencies[int(len(latencies) * 0.95)] if latencies else 0.0

    label_bs = (
        f"{batch_size // 1024} KB"
        if batch_size < 1048576
        else "1024 KB (Sub-B)"
    )
    print(
        f"{label_bs:<15} | {linger_ms:<11} | {throughput:<18.2f} |"
        f" {mb_sec:<8.2f} | {avg_lat:<16.2f} | {p95_lat:<13.2f}"
    )


def experiment_2_compression():
  print("\n" + "=" * 82)
  print("ЕКСПЕРИМЕНТ 2: ПОРІВНЯННЯ АЛГОРИТМІВ СТИСНЕННЯ (NONE, SNAPPY, LZ4, ZSTD)")
  print("=" * 82)

  num_records = 5000
  payloads = [
      json.dumps(generate_smart_meter_payload(i % 5000 + 1)).encode("utf-8")
      for i in range(num_records)
  ]
  raw_bytes = b"".join(payloads)
  baseline_bytes = len(raw_bytes)

  algos = ["none", "snappy", "lz4", "zstd"]
  results = []

  for algo in algos:
    topic = f"smart-comp-{algo}"

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        compression_type=None if algo == "none" else algo,
        batch_size=262144,
        linger_ms=20,
        acks=1,
    )

    latencies = []
    t_start = time.perf_counter()
    for p in payloads:
      msg_t = time.perf_counter()
      producer.send(topic, value=p).add_callback(
          lambda _, st=msg_t: latencies.append(
              (time.perf_counter() - st) * 1000.0
          )
      )
    producer.flush()
    elapsed = time.perf_counter() - t_start
    producer.close()

    # Розрахунок точного розміру батчу після стиснення відповідним кодеком
    if algo == "none":
      compressed_bytes = baseline_bytes
    elif algo == "snappy":
      compressed_bytes = len(snappy.compress(raw_bytes))
    elif algo == "lz4":
      compressed_bytes = len(lz4.frame.compress(raw_bytes))
    elif algo == "zstd":
      compressed_bytes = len(zstd.ZstdCompressor().compress(raw_bytes))

    ratio = (
        0.0
        if algo == "none"
        else max(0.0, (1.0 - (compressed_bytes / baseline_bytes)) * 100.0)
    )
    throughput = num_records / elapsed
    avg_lat = sum(latencies) / len(latencies) if latencies else 0.0
    results.append(
        (algo.upper(), throughput, avg_lat, compressed_bytes / 1024.0, ratio)
    )

  print(
      f"{'Алгоритм':<10} | {'Throughput (rec/s)':<18} | {'Avg Latency (ms)':<16} |"
      f" {'Розмір батчу (KB)':<18} | {'Compression Ratio':<17}"
  )
  print("-" * 92)
  for algo, thr, lat, kb, ratio in results:
    print(
        f"{algo:<10} | {thr:<18.2f} | {lat:<16.2f} | {kb:<18.2f} |"
        f" {ratio:>15.2f}%"
    )

def experiment_3_partitioning():
  print("\n" + "=" * 82)
  print("ЕКСПЕРИМЕНТ 3: МАСШТАБУВАННЯ ЗА ПАРТИЦІЯМИ ТА KEY-BASED РОЗПОДІЛ")
  print("=" * 82)

  num_records = 6000
  records = [generate_smart_meter_payload(i % 5000 + 1) for i in range(num_records)]
  encoded = [
      (
          r["tariff_zone"].encode("utf-8"),
          json.dumps(r).encode("utf-8"),
          r["tariff_zone"],
      )
      for r in records
  ]

  part_configs = [6, 12, 24]
  baseline_thr = 0.0
  key_distribution_6 = defaultdict(Counter)

  print(
      f"{'Топік':<16} | {'Партицій':<9} | {'Throughput (rec/s)':<18} |"
      f" {'Scaling Factor':<15}"
  )
  print("-" * 68)

  for parts in part_configs:
    topic = f"smart-part-{parts}"
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        batch_size=131072,
        linger_ms=10,
        acks=1,
    )

    t_start = time.perf_counter()
    for key_b, val_b, zone_str in encoded:
      fut = producer.send(topic, key=key_b, value=val_b)
      if parts == 6:
        fut.add_callback(
            lambda meta, z=zone_str: key_distribution_6[z].update(
                [meta.partition]
            )
        )
    producer.flush()
    elapsed = time.perf_counter() - t_start
    producer.close()

    thr = num_records / elapsed
    if parts == 6:
      baseline_thr = thr
    scale = thr / baseline_thr
    print(f"{topic:<16} | {parts:<9} | {thr:<18.2f} | {scale:>13.2f}x")

  print("\n[*] Розподіл повідомлень за ключем tariff_zone у топіку smart-part-6 (6 партицій):")
  print(f"{'Ключ (tariff_zone)':<20} | {'Цільова партиція':<18} | {'Кількість повідомлень':<22}")
  print("-" * 68)
  for zone in ["day", "night", "peak"]:
    for part_id, cnt in sorted(key_distribution_6[zone].items()):
      print(f"{zone:<20} | Partition {part_id:<8} | {cnt:<22}")


if __name__ == "__main__":
  print("Запуск повного циклу бенчмарків Варіанту 4 (Підваріант B)...")
  ensure_topics()
  experiment_1_batch_linger()
  experiment_2_compression()
  experiment_3_partitioning()
  print("\nУсі експерименти успішно завершено!")