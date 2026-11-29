import datetime
import random
import time
import warnings
from gevent import monkey

monkey.patch_all()
warnings.filterwarnings("ignore", category=DeprecationWarning)

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args


def init_database():
  """Підключення до Cassandra та створення структури даних"""
  print("Підключення до Apache Cassandra...")
  cluster = Cluster(["127.0.0.1"], port=9042)
  session = cluster.connect()

  session.execute("""
        CREATE KEYSPACE IF NOT EXISTS lviv_smart_grid 
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
    """)
  session.set_keyspace("lviv_smart_grid")

  # Таблиця 1а: CLUSTERING ORDER BY (reading_time DESC)
  session.execute("""
        CREATE TABLE IF NOT EXISTS meter_readings_desc (
            meter_id text,
            reading_date date,
            reading_time timestamp,
            active_power_kw double,
            reactive_power_kvar double,
            voltage double,
            current double,
            frequency double,
            tariff_zone text,
            PRIMARY KEY ((meter_id, reading_date), reading_time)
        ) WITH CLUSTERING ORDER BY (reading_time DESC);
    """)

  # Таблиця 1б: CLUSTERING ORDER BY (reading_time ASC)
  session.execute("""
        CREATE TABLE IF NOT EXISTS meter_readings_asc (
            meter_id text,
            reading_date date,
            reading_time timestamp,
            active_power_kw double,
            reactive_power_kvar double,
            voltage double,
            current double,
            tariff_zone text,
            PRIMARY KEY ((meter_id, reading_date), reading_time)
        ) WITH CLUSTERING ORDER BY (reading_time ASC);
    """)

  # Таблиця 3: Агреговані показники по районах
  session.execute("""
        CREATE TABLE IF NOT EXISTS district_hourly_metrics (
            district text,
            stat_date date,
            stat_hour int,
            avg_active_power double,
            peak_active_power double,
            total_consumption_kwh double,
            meters_reporting int,
            PRIMARY KEY ((district, stat_date), stat_hour)
        ) WITH CLUSTERING ORDER BY (stat_hour ASC);
    """)

  # Таблиця 4: Історія аномалій
  session.execute("""
        CREATE TABLE IF NOT EXISTS abnormal_consumption_history (
            district text,
            event_date date,
            event_time timestamp,
            meter_id text,
            anomaly_type text,
            measured_value double,
            threshold_value double,
            PRIMARY KEY ((district, event_date), event_time, meter_id)
        ) WITH CLUSTERING ORDER BY (event_time DESC, meter_id ASC);
    """)

  print("Схема даних (Keyspace та таблиці ASC/DESC) успішно ініціалізована!")
  return cluster, session


def populate_fleet_telemetry(session, num_meters, target_date):
  """Пакетна генерація добових профілів для багатьох лічильників Львова"""
  print(
      f"\n⚡ Генерація добових даних для {num_meters} лічильників"
      f" (METER_LV_0001..METER_LV_{num_meters:04d}) за {target_date}..."
  )

  insert_asc = session.prepare("""
        INSERT INTO meter_readings_asc (
            meter_id, reading_date, reading_time, active_power_kw, 
            reactive_power_kvar, voltage, current, tariff_zone
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """)

  insert_desc = session.prepare("""
        INSERT INTO meter_readings_desc (
            meter_id, reading_date, reading_time, active_power_kw, 
            reactive_power_kvar, voltage, current, frequency, tariff_zone
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)

  hourly_load_weights = {
      0: 1.4, 1: 1.1, 2: 0.9, 3: 0.8, 4: 0.7, 5: 0.9,
      6: 1.8, 7: 3.6, 8: 4.8, 9: 4.2, 10: 3.5, 11: 3.2,
      12: 3.0, 13: 2.9, 14: 3.1, 15: 3.4, 16: 4.0, 17: 5.6,
      18: 7.8, 19: 9.6, 20: 11.4, 21: 8.9, 22: 5.1, 23: 2.8,
  }

  params_asc = []
  params_desc = []
  meter_ids = []

  for idx in range(1, num_meters + 1):
    m_id = f"METER_LV_{idx:04d}"
    meter_ids.append(m_id)
    # Індивідуальний коефіцієнт споживача (щоб лічильники відрізнялися за навантаженням)
    consumer_factor = 0.65 if idx == 42 else (1.25 if idx == 142 else random.uniform(0.6, 1.4))

    for hour in range(24):
      ts = datetime.datetime.combine(
          target_date, datetime.time(hour=hour, minute=0)
      )
      base_power = hourly_load_weights[hour] * consumer_factor
      active_power = round(max(0.2, base_power + random.uniform(-0.25, 0.35)), 2)
      reactive_power = round(active_power * random.uniform(0.15, 0.25), 2)
      voltage = round(random.uniform(216.0, 224.0), 1)
      current = round((active_power * 1000) / voltage, 2)
      frequency = round(random.uniform(49.92, 50.08), 2)

      if 23 <= hour or hour < 7:
        tariff = "night"
      elif 18 <= hour < 22:
        tariff = "peak"
      else:
        tariff = "day"

      params_asc.append((
          m_id, target_date, ts, active_power,
          reactive_power, voltage, current, tariff
      ))
      params_desc.append((
          m_id, target_date, ts, active_power,
          reactive_power, voltage, current, frequency, tariff
      ))

  t0 = time.perf_counter()
  execute_concurrent_with_args(session, insert_asc, params_asc, concurrency=64)
  t_asc = time.perf_counter() - t0

  t1 = time.perf_counter()
  execute_concurrent_with_args(session, insert_desc, params_desc, concurrency=64)
  t_desc = time.perf_counter() - t1

  print(
      f"Записано по {len(params_asc)} записів ({num_meters} лічильників × 24 год) у кожну таблицю:"
  )
  print(f"   • meter_readings_asc:  {t_asc:.2f} с ({len(params_asc)/t_asc:.0f} rec/s)")
  print(f"   • meter_readings_desc: {t_desc:.2f} с ({len(params_desc)/t_desc:.0f} rec/s)")
  return meter_ids


def benchmark_asc_vs_desc(session, meter_ids, target_date, iterations=300):
  """Порівняння продуктивності Clustering Key: reading_time ASC vs DESC"""
  print("\n" + "=" * 78)
  print(f"ПОРІВНЯННЯ CLUSTERING KEY: TIMESTAMP ASC vs DESC ({iterations} запитів)")
  print("=" * 78)

  # Підготовлені запити для обох таблиць
  q_asc_first = session.prepare(
      "SELECT * FROM meter_readings_asc WHERE meter_id = ? AND reading_date = ? LIMIT 1"
  )
  q_desc_latest = session.prepare(
      "SELECT * FROM meter_readings_desc WHERE meter_id = ? AND reading_date = ? LIMIT 1"
  )
  # Отримання найновішого запису з ASC-таблиці вимагає зворотного сканування (ORDER BY DESC)
  q_asc_latest_reverse = session.prepare(
      "SELECT * FROM meter_readings_asc WHERE meter_id = ? AND reading_date = ? ORDER BY reading_time DESC LIMIT 1"
  )
  q_asc_last5 = session.prepare(
      "SELECT * FROM meter_readings_asc WHERE meter_id = ? AND reading_date = ? ORDER BY reading_time DESC LIMIT 5"
  )
  q_desc_last5 = session.prepare(
      "SELECT * FROM meter_readings_desc WHERE meter_id = ? AND reading_date = ? LIMIT 5"
  )
  q_asc_full_day = session.prepare(
      "SELECT * FROM meter_readings_asc WHERE meter_id = ? AND reading_date = ?"
  )
  q_desc_full_day = session.prepare(
      "SELECT * FROM meter_readings_desc WHERE meter_id = ? AND reading_date = ?"
  )

  sample_meters = [random.choice(meter_ids) for _ in range(iterations)]

  def measure(stmt):
    latencies = []
    t_start = time.perf_counter()
    for m_id in sample_meters:
      t_q = time.perf_counter()
      list(session.execute(stmt, (m_id, target_date)))
      latencies.append((time.perf_counter() - t_q) * 1000.0)
    total_ms = (time.perf_counter() - t_start) * 1000.0
    latencies.sort()
    avg_ms = sum(latencies) / len(latencies)
    p95_ms = latencies[int(len(latencies) * 0.95)]
    return avg_ms, p95_ms, total_ms

  tests = [
      ("Останній актуальний зріз (LIMIT 1)", q_asc_latest_reverse, q_desc_latest),
      ("Останні 5 вимірів (LIMIT 5)", q_asc_last5, q_desc_last5),
      ("Перший зріз початку доби (LIMIT 1)", q_asc_first, q_desc_latest),
      ("Повна вибірка за добу (24 точки)", q_asc_full_day, q_desc_full_day),
  ]

  print(
      f"{'Шаблон запиту':<36} | {'ASC avg / p95 (мс)':<20} | {'DESC avg / p95 (мс)':<20}"
  )
  print("-" * 82)
  for label, stmt_asc, stmt_desc in tests:
    asc_avg, asc_p95, _ = measure(stmt_asc)
    desc_avg, desc_p95, _ = measure(stmt_desc)
    print(
        f"{label:<36} | {asc_avg:>6.2f} / {asc_p95:>6.2f} мс  | {desc_avg:>6.2f} / {desc_p95:>6.2f} мс"
    )
  print("-" * 82)


def execute_subvariant_b_comparison(session, meter_1, meter_2, target_date):
  """Виконання завдання ПІДВАРІАНТУ B: порівняння двох об'єктів (лічильників)"""
  print("\n" + "=" * 78)
  print(f"ПОРІВНЯЛЬНИЙ АНАЛІЗ ДВОХ ОБ'ЄКТІВ (Підваріант B) за {target_date}")
  print("=" * 78)

  query = session.prepare("""
        SELECT reading_time, active_power_kw, reactive_power_kvar, voltage, tariff_zone
        FROM meter_readings_desc
        WHERE meter_id = ? AND reading_date = ?
    """)

  def calc_meter_stats(m_id):
    rows = list(session.execute(query, (m_id, target_date)))
    avg_p = sum(r.active_power_kw for r in rows) / len(rows)
    max_p = max(r.active_power_kw for r in rows)
    total_kwh = sum(r.active_power_kw for r in rows)
    avg_v = sum(r.voltage for r in rows) / len(rows)
    return {
        "meter_id": m_id,
        "count": len(rows),
        "avg_power": round(avg_p, 2),
        "peak_power": round(max_p, 2),
        "total_kwh": round(total_kwh, 2),
        "avg_voltage": round(avg_v, 1),
    }

  s1 = calc_meter_stats(meter_1)
  s2 = calc_meter_stats(meter_2)

  print(
      f"{'Об’єкт':<15} | {'Записів':<8} | {'Сер. потужність':<16} | {'Пік (кВт)':<10} | {'Добове спож.':<13} | {'Сер. U (В)':<10}"
  )
  print("-" * 82)
  for s in (s1, s2):
    print(
        f"{s['meter_id']:<15} | {s['count']:<8} | {s['avg_power']:>11.2f} кВт | {s['peak_power']:>9.2f} | {s['total_kwh']:>9.2f} кВт·год | {s['avg_voltage']:>8.1f}"
    )
  print("-" * 82)

  higher, lower = (s2, s1) if s2["avg_power"] > s1["avg_power"] else (s1, s2)
  diff_pct = ((higher["avg_power"] - lower["avg_power"]) / lower["avg_power"]) * 100.0

  print("\nКОРОТКЕ ПОРІВНЯННЯ (Підваріант B)")
  print(
      f"   Лічильник 1 ({s1['meter_id']}) – {s1['avg_power']:.2f} кВт, "
      f"Лічильник 2 ({s2['meter_id']}) – {s2['avg_power']:.2f} кВт "
      f"→ {higher['meter_id']} має на {diff_pct:.1f}% вище середнє навантаження."
  )
  print("\nВИСНОВОК")
  print(
      f"   Споживач {higher['meter_id']} демонструє вищу середньодобову потужність ({higher['avg_power']:.2f} кВт проти "
      f"{lower['avg_power']:.2f} кВт) та пікове навантаження ({higher['peak_power']:.2f} кВт у вечірній зоні PEAK), "
      f"що свідчить про більшу концентрацію енергоємних приладів порівняно з більш рівномірним і ощадливим профілем {lower['meter_id']}."
  )
  print("=" * 78)


def insert_sample_aggregates_and_anomalies(session, target_date):
  """Наповнення таблиць районних агрегатів та історії аномалій"""
  districts_data = [
      ("Галицький", 20, 8.45, 12.10, 42250.0, 950),
      ("Сихівський", 20, 9.12, 13.80, 45600.0, 1450),
      ("Франківський", 20, 7.95, 11.40, 39750.0, 1100),
      ("Шевченківський", 20, 8.20, 12.50, 41000.0, 1500),
  ]
  ins_dist = session.prepare("""
        INSERT INTO district_hourly_metrics (
            district, stat_date, stat_hour, avg_active_power, 
            peak_active_power, total_consumption_kwh, meters_reporting
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
    """)
  for d, h, avg_p, peak_p, tot, cnt in districts_data:
    session.execute(ins_dist, (d, target_date, h, avg_p, peak_p, tot, cnt))

  session.execute("""
        INSERT INTO abnormal_consumption_history (
            district, event_date, event_time, meter_id, 
            anomaly_type, measured_value, threshold_value
        ) VALUES (
            'Сихівський', '2026-09-22', toTimestamp(now()), 'METER_LV_0142', 
            'OVERLOAD_SPIKE', 14.85, 12.00
        );
    """)


def main():
  cluster, session = init_database()
  target_date = datetime.date(2026, 9, 22)

  try:
    # Генеруємо дані для 250 лічильників (6000 записів у кожну таблицю)
    meter_ids = populate_fleet_telemetry(session, num_meters=250, target_date=target_date)
    insert_sample_aggregates_and_anomalies(session, target_date)
    benchmark_asc_vs_desc(session, meter_ids, target_date, iterations=300)
    execute_subvariant_b_comparison(session, "METER_LV_0042", "METER_LV_0142", target_date)
  finally:
    session.shutdown()
    cluster.shutdown()
    print("\n🔌 З'єднання з Cassandra закрито.")


if __name__ == "__main__":
  main()