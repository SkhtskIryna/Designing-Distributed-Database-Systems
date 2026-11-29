import random
import time
from datetime import datetime, timedelta
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

DISTRICTS = [
    'Галицький',
    'Франківський',
    'Сихівський',
    'Шевченківський',
    'Личаківський',
    'Залізничний',
]


def get_tariff_zone(hour: int) -> str:
  if 23 <= hour or hour < 7:
    return 'NIGHT'
  elif 18 <= hour < 22:
    return 'PEAK'
  else:
    return 'DAY'


def build_record(meter: str, district: str, rec_time: datetime):
  bucket_hr = rec_time.replace(minute=0, second=0, microsecond=0)
  bucket_dt = rec_time.date()
  tz = get_tariff_zone(rec_time.hour)

  if tz == 'PEAK':
    p_kw = round(random.uniform(5.5, 11.5), 2)
  elif tz == 'DAY':
    p_kw = round(random.uniform(1.8, 5.5), 2)
  else:
    p_kw = round(random.uniform(0.4, 2.0), 2)

  q_kvar = round(p_kw * random.uniform(0.15, 0.30), 2)
  u_v = round(random.uniform(217.0, 233.0), 1)
  freq = (
      round(
          random.choice(
              [random.uniform(49.4, 49.78), random.uniform(50.22, 50.48)]
          ),
          3,
      )
      if random.random() < 0.04
      else round(random.uniform(49.85, 50.15), 3)
  )
  cos_phi = round(random.uniform(0.88, 0.98), 2)

  return (
      (meter, rec_time, district, p_kw, q_kvar, u_v, freq, cos_phi, tz),
      (
          district,
          meter,
          bucket_hr,
          rec_time,
          p_kw,
          q_kvar,
          u_v,
          freq,
          cos_phi,
          tz,
      ),
      (
          district,
          meter,
          bucket_dt,
          rec_time,
          p_kw,
          q_kvar,
          u_v,
          freq,
          cos_phi,
          tz,
      ),
  )


def run_generator(total_target=1_000_000, batch_size=5000, days_back=7):
  cluster = Cluster(['127.0.0.1'], port=9042)
  session = cluster.connect('lviv_smart_grid_opt')
  session.default_timeout = 60.0  # Увеличенный таймаут при активных Materialized Views

  insert_simple = session.prepare("""
        INSERT INTO meter_readings_simple 
        (meter_id, reading_time, district, active_power_kw, reactive_power_kvar, voltage, frequency, power_factor, tariff_zone)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)
  insert_hourly = session.prepare("""
        INSERT INTO meter_readings_hourly 
        (district, meter_id, bucket_hour, reading_time, active_power_kw, reactive_power_kvar, voltage, frequency, power_factor, tariff_zone)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)
  insert_daily = session.prepare("""
        INSERT INTO meter_readings_daily 
        (district, meter_id, bucket_date, reading_time, active_power_kw, reactive_power_kvar, voltage, frequency, power_factor, tariff_zone)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)

  print(
      f'[*] Генерація {total_target:,} записів у кожну з 3 схем (1000'
      ' лічильників)...',
      flush=True,
  )
  start_time = time.time()
  now = datetime.now()
  meters = [f'METER_LV_{i:04d}' for i in range(1, 1001)]

  # 1. Плотный поток каждые 30 сек за 7 суток для контрольного счётчика METER_LV_0042 (20 160 точек)
  dense_simple, dense_hourly, dense_daily = [], [], []
  target_m = 'METER_LV_0042'
  target_d = DISTRICTS[hash(target_m) % len(DISTRICTS)]
  for step in range(days_back * 2880):
    rec_t = now - timedelta(seconds=step * 30)
    s_row, h_row, d_row = build_record(target_m, target_d, rec_t)
    dense_simple.append(s_row)
    dense_hourly.append(h_row)
    dense_daily.append(d_row)

  for i in range(0, len(dense_simple), batch_size):
    execute_concurrent_with_args(
        session, insert_simple, dense_simple[i : i + batch_size], concurrency=40
    )
    execute_concurrent_with_args(
        session, insert_hourly, dense_hourly[i : i + batch_size], concurrency=40
    )
    execute_concurrent_with_args(
        session, insert_daily, dense_daily[i : i + batch_size], concurrency=40
    )

  inserted = len(dense_simple)
  print(
      f' -> Завантажено контрольний профіль METER_LV_0042 ({inserted:,} записів)...',
      flush=True,
  )

  # 2. Массовая загрузка остальных записей до 1 000 000 по всем 1000 счётчикам
  t_simple, t_hourly, t_daily = 0.0, 0.0, 0.0
  next_report = 50_000

  while inserted < total_target:
    chunk = min(batch_size, total_target - inserted)
    args_simple, args_hourly, args_daily = [], [], []

    for _ in range(chunk):
      meter = random.choice(meters)
      district = DISTRICTS[hash(meter) % len(DISTRICTS)]
      rec_time = now - timedelta(seconds=random.randint(0, days_back * 86400))
      s_row, h_row, d_row = build_record(meter, district, rec_time)
      args_simple.append(s_row)
      args_hourly.append(h_row)
      args_daily.append(d_row)

    t0 = time.perf_counter()
    execute_concurrent_with_args(
        session, insert_simple, args_simple, concurrency=40
    )
    t_simple += time.perf_counter() - t0

    t0 = time.perf_counter()
    execute_concurrent_with_args(
        session, insert_hourly, args_hourly, concurrency=40
    )
    t_hourly += time.perf_counter() - t0

    t0 = time.perf_counter()
    execute_concurrent_with_args(
        session, insert_daily, args_daily, concurrency=40
    )
    t_daily += time.perf_counter() - t0

    inserted += chunk
    if inserted >= next_report or inserted >= total_target:
      rate = inserted / (time.time() - start_time)
      print(
          f' -> Оброблено {inserted:,}/{total_target:,} | Швидкість:'
          f' {rate:.1f} оп/сек',
          flush=True,
      )
      next_report += 50_000

  bulk_count = total_target - len(dense_simple)
  print('\n' + '=' * 65, flush=True)
  print('ПІДСУМКИ ШВИДКОСТІ ЗАПИСУ (WRITE THROUGHPUT) ЗА СХЕМАМИ:', flush=True)
  print(f'  * Simple (Wide Row):  {bulk_count / t_simple:,.1f} оп/сек', flush=True)
  print(f'  * Hourly Bucketing:   {bulk_count / t_hourly:,.1f} оп/сек', flush=True)
  print(f'  * Daily Bucketing:    {bulk_count / t_daily:,.1f} оп/сек', flush=True)
  print('=' * 65, flush=True)

  # 3. Генерация предварительно агрегированных суточных метрик
  print('[*] Генерація даних для district_tariff_daily_aggregates...', flush=True)
  insert_agg = session.prepare("""
        INSERT INTO district_tariff_daily_aggregates 
        (district, stat_date, tariff_zone, avg_active_power, peak_active_power, avg_frequency, total_consumption_kwh, records_count)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """)
  for d in DISTRICTS:
    for offset in range(days_back):
      d_date = (now - timedelta(days=offset)).date()
      for zone in ['NIGHT', 'DAY', 'PEAK']:
        avg_p = round(random.uniform(1.5, 8.0), 2)
        peak_p = round(avg_p * random.uniform(1.3, 1.8), 2)
        session.execute(
            insert_agg,
            (
                d,
                d_date,
                zone,
                avg_p,
                peak_p,
                50.002,
                round(avg_p * 8 * 200, 2),
                240,
            ),
        )

  cluster.shutdown()
  print(f'[+] Успішно завершено за {time.time() - start_time:.2f} с.', flush=True)


if __name__ == '__main__':
  run_generator(total_target=1_000_000, batch_size=5000, days_back=7)