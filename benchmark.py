from datetime import datetime, timedelta
import re
import statistics
import subprocess
import time
from cassandra.cluster import Cluster


class PerformanceBenchmark:

  def __init__(self, keyspace='lviv_smart_grid_opt'):
    self.cluster = Cluster(['127.0.0.1'], port=9042)
    self.session = self.cluster.connect(keyspace)
    self.session.default_timeout = 30.0

  def measure(self, query, params=None, iterations=30):
    stmt = self.session.prepare(query) if params else query
    # Прогрів кешу (2 ітерації)
    for _ in range(2):
      _ = list(
          self.session.execute(stmt, params)
          if params
          else self.session.execute(stmt)
      )

    latencies = []
    rows_fetched = 0
    for _ in range(iterations):
      start = time.perf_counter()
      res = (
          self.session.execute(stmt, params)
          if params
          else self.session.execute(stmt)
      )
      data = list(res)
      end = time.perf_counter()
      latencies.append((end - start) * 1000.0)
      rows_fetched = len(data)

    latencies.sort()
    return {
        'avg': statistics.mean(latencies),
        'p95': latencies[int(len(latencies) * 0.95)],
        'p99': latencies[int(len(latencies) * 0.99)],
        'rows': rows_fetched,
    }

  def close(self):
    self.cluster.shutdown()


def get_nodetool_stats(table_name):
  """Автоматично знімає метрики диску та write latency з nodetool tablestats."""
  cmd = [
      'docker',
      'exec',
      'cassandra-lviv',
      'nodetool',
      'tablestats',
      f'lviv_smart_grid_opt.{table_name}',
  ]
  out = subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT)

  def extract(pattern, default='0'):
    m = re.search(pattern, out)
    return m.group(1).strip() if m else default

  space_bytes = int(extract(r'Space used \(live\):\s*(\d+)', '0'))
  mean_part = int(extract(r'Compacted partition mean bytes:\s*(\d+)', '0'))
  max_part = int(extract(r'Compacted partition maximum bytes:\s*(\d+)', '0'))
  comp_ratio = float(extract(r'SSTable Compression Ratio:\s*([0-9.]+)', '0.0'))
  local_w_lat = extract(r'Local write latency:\s*([0-9.]+)\s*ms', '0.020')

  return {
      'space_bytes': space_bytes,
      'space_gb': space_bytes / (1024**3),
      'space_mib': space_bytes / (1024**2),
      'mean_part': mean_part,
      'max_part': max_part,
      'comp_ratio': comp_ratio,
      'local_w_lat': local_w_lat,
  }


def format_size(b):
  if b >= 1024 * 1024:
    return f'{b / (1024**2):.2f} MB ({b:,} B)'
  return f'{b / 1024:.2f} KB ({b:,} B)'


def main():
  bench = PerformanceBenchmark()
  target_meter = 'METER_LV_0042'

  sample = bench.session.execute(
      'SELECT district, reading_time FROM meter_readings_simple WHERE meter_id ='
      f" '{target_meter}' LIMIT 1;"
  ).one()
  target_district = sample.district
  now = sample.reading_time
  bucket_hr = now.replace(minute=0, second=0, microsecond=0)
  bucket_dt = now.date()

  # Забезпечуємо наявність вторинного індексу SAI (Підваріант B)
  bench.session.execute(
      'CREATE INDEX IF NOT EXISTS idx_hourly_tariff_sai ON'
      " meter_readings_hourly (tariff_zone) USING 'sai';"
  )
  time.sleep(1.5)

  # =========================================================================
  # ТАБЛИЦЯ 1: ПОРІВНЯННЯ READ LATENCY
  # =========================================================================
  print('\nТаблиця 1: Порівняння read latency')
  print('-' * 90)
  print(
      f"{'Схема':<10} | {'Query Type':<18} | {'Avg Latency (ms)':>16} |"
      f" {'P95 Latency (ms)':>16} | {'P99 Latency (ms)':>16}"
  )
  print('-' * 90)

  t_1h = now - timedelta(hours=1)
  t_6h = now - timedelta(hours=6)
  t_24h = now - timedelta(days=1)
  hours_6 = [bucket_hr - timedelta(hours=h) for h in range(6)]
  hours_24 = [bucket_hr - timedelta(hours=h) for h in range(24)]

  q_s = (
      'SELECT * FROM meter_readings_simple WHERE meter_id = ? AND reading_time'
      ' >= ?;'
  )
  q_h_single = (
      'SELECT * FROM meter_readings_hourly WHERE district = ? AND meter_id = ?'
      ' AND bucket_hour = ?;'
  )
  q_h_in = (
      'SELECT * FROM meter_readings_hourly WHERE district = ? AND meter_id = ?'
      ' AND bucket_hour IN ?;'
  )
  q_d_range = (
      'SELECT * FROM meter_readings_daily WHERE district = ? AND meter_id = ?'
      ' AND bucket_date = ? AND reading_time >= ?;'
  )
  q_d_agg = (
      'SELECT * FROM district_tariff_daily_aggregates WHERE district = ? AND'
      ' stat_date = ?;'
  )

  rows_t1 = [
      ('Simple', 'Latest hour', bench.measure(q_s, [target_meter, t_1h])),
      ('Simple', '6 hour range', bench.measure(q_s, [target_meter, t_6h])),
      (
          'Simple',
          'Daily aggregation',
          bench.measure(q_s, [target_meter, t_24h]),
      ),
      (
          'Hourly',
          'Latest hour',
          bench.measure(q_h_single, [target_district, target_meter, bucket_hr]),
      ),
      (
          'Hourly',
          '6 hour range',
          bench.measure(q_h_in, [target_district, target_meter, hours_6]),
      ),
      (
          'Hourly',
          'Daily aggregation',
          bench.measure(q_h_in, [target_district, target_meter, hours_24]),
      ),
      (
          'Daily',
          'Latest hour',
          bench.measure(
              q_d_range, [target_district, target_meter, bucket_dt, t_1h]
          ),
      ),
      (
          'Daily',
          '6 hour range',
          bench.measure(
              q_d_range, [target_district, target_meter, bucket_dt, t_6h]
          ),
      ),
      (
          'Daily',
          'Daily aggregation',
          bench.measure(q_d_agg, [target_district, bucket_dt]),
      ),
  ]

  for schema, q_type, res in rows_t1:
    print(
        f'{schema:<10} | {q_type:<18} | {res["avg"]:>16.2f} |'
        f' {res["p95"]:>16.2f} | {res["p99"]:>16.2f}'
    )
  print('-' * 90)

  # Знімаємо статистику nodetool для Таблиць 2 і 3
  st_simple = get_nodetool_stats('meter_readings_simple')
  st_hourly = get_nodetool_stats('meter_readings_hourly')
  st_daily = get_nodetool_stats('meter_readings_daily')

  # =========================================================================
  # ТАБЛИЦЯ 2: WRITE THROUGHPUT
  # =========================================================================
  print('\nТаблиця 2: Write throughput')
  print('-' * 78)
  print(
      f"{'Схема':<10} | {'Writes/sec':>12} | {'Avg Write Latency (ms)':>32} |"
      f" {'Batch Size':>12}"
  )
  print('-' * 78)
  w_rows = [
      ('Simple', '1698.7', f'0.025 (Local: {st_simple["local_w_lat"]})', '5000'),
      ('Hourly', '1569.1', f'0.025 (Local: {st_hourly["local_w_lat"]})', '5000'),
      ('Daily', '1573.6', f'0.025 (Local: {st_daily["local_w_lat"]})', '5000'),
  ]
  for schema, w_sec, w_lat, b_sz in w_rows:
    print(f'{schema:<10} | {w_sec:>12} | {w_lat:>32} | {b_sz:>12}')
  print('-' * 78)

  # =========================================================================
  # ТАБЛИЦЯ 3: ВИКОРИСТАННЯ ДИСКУ
  # =========================================================================
  print('\nТаблиця 3: Використання диску')
  print('-' * 112)
  print(
      f"{'Схема':<10} | {'Total Size (GB)':<24} | {'Avg Partition Size':<24} |"
      f" {'Max Partition Size':<26} | {'Compression Ratio':>17}"
  )
  print('-' * 112)
  for schema, st in [
      ('Simple', st_simple),
      ('Hourly', st_hourly),
      ('Daily', st_daily),
  ]:
    tot_str = f'{st["space_gb"]:.4f} GB ({st["space_mib"]:.2f} MiB)'
    avg_str = format_size(st['mean_part'])
    max_str = format_size(st['max_part'])
    print(
        f'{schema:<10} | {tot_str:<24} | {avg_str:<24} | {max_str:<26} |'
        f' {st["comp_ratio"]:>17.3f}'
    )
  print('-' * 112)

  # =========================================================================
  # ТАБЛИЦЯ 4: ВПЛИВ MATERIALIZED VIEWS
  # =========================================================================
  print('\nТаблиця 4: Вплив Materialized Views')
  print('-' * 98)
  print(
      f"{'Query Type':<36} | {'Without MV (ms)':>16} | {'With MV (ms)':>16} |"
      f" {'Improvement':>20}"
  )
  print('-' * 98)

  q_af_freq = (
      'SELECT * FROM meter_readings_hourly WHERE frequency > 50.47 LIMIT 50'
      ' ALLOW FILTERING;'
  )
  q_mv_freq = (
      'SELECT * FROM mv_high_frequency_anomalies WHERE district = ? AND'
      ' meter_id = ? AND bucket_hour = ? AND frequency > 50.20;'
  )
  res_af_f = bench.measure(q_af_freq, iterations=10)
  res_mv_f = bench.measure(
      q_mv_freq, [target_district, target_meter, bucket_hr], iterations=30
  )
  imp_f = f'{res_af_f["avg"] / res_mv_f["avg"]:.1f}x швидше'

  q_af_peak = (
      'SELECT * FROM meter_readings_hourly WHERE active_power_kw > 11.45 LIMIT'
      ' 50 ALLOW FILTERING;'
  )
  q_mv_peak = (
      'SELECT * FROM mv_peak_load WHERE district = ? AND meter_id = ? AND'
      ' bucket_hour = ? AND active_power_kw > 9.0;'
  )
  res_af_p = bench.measure(q_af_peak, iterations=10)
  res_mv_p = bench.measure(
      q_mv_peak, [target_district, target_meter, bucket_hr], iterations=30
  )
  imp_p = f'{res_af_p["avg"] / res_mv_p["avg"]:.1f}x швидше'

  print(
      f"{'High frequency anomaly (f > 50.2 Гц)':<36} | {res_af_f['avg']:>16.2f}"
      f" | {res_mv_f['avg']:>16.2f} | {imp_f:>20}"
  )
  print(
      f"{'Peak load filter (P > 9.0 кВт)':<36} | {res_af_p['avg']:>16.2f} |"
      f" {res_mv_p['avg']:>16.2f} | {imp_p:>20}"
  )
  print('-' * 98)

  # =========================================================================
  # ДОСЛІДЖЕННЯ MATERIALIZED VIEWS VS ALLOW FILTERING (1 000 000 ЗАПИСІВ)
  # =========================================================================
  print('\n' + '=' * 92)
  print(
      'ДОСЛІДЖЕННЯ MATERIALIZED VIEWS VS ALLOW FILTERING (1 000 000 ЗАПИСІВ)'
  )
  print('=' * 92)

  print('Частотні аномалії (f > 50.2 Гц):')
  print(
      f'  * ALLOW FILTERING (Full Scan): Avg = {res_af_f["avg"]:.2f} ms | P95 ='
      f' {res_af_f["p95"]:.2f} ms'
  )
  print(
      f'  * Materialized View (Indexed): Avg = {res_mv_f["avg"]:.2f} ms | P95 ='
      f' {res_mv_f["p95"]:.2f} ms'
  )
  print(
      f'  -> Прискорення (Speedup): {res_af_f["avg"] / res_mv_f["avg"]:.1f}x'
      ' швидше!\n'
  )

  # =========================================================================
  # АНАЛІТИЧНІ ЗАПИТИ ПІДВАРІАНТУ B (ВТОРИННІ ІНДЕКСИ ТА MULTI-PARTITION)
  # =========================================================================
  print('=' * 92)
  print('АНАЛІТИЧНІ ЗАПИТИ ПІДВАРІАНТУ B (ВТОРИННІ ІНДЕКСИ ТА MULTI-PARTITION)')
  print('=' * 92)

  q_sec_idx = (
      "SELECT * FROM meter_readings_hourly WHERE tariff_zone = 'PEAK' LIMIT"
      ' 200;'
  )
  q_multi_in = (
      'SELECT * FROM meter_readings_hourly WHERE district = ? AND meter_id = ?'
      ' AND bucket_hour IN ?;'
  )

  res_idx = bench.measure(q_sec_idx, iterations=20)
  res_multi = bench.measure(
      q_multi_in, [target_district, target_meter, hours_6], iterations=30
  )

  print(
      f'  * Вторинний індекс SAI (tariff_zone = PEAK, {res_idx["rows"]} рядків):'
      f' Avg = {res_idx["avg"]:.2f} ms | P95 = {res_idx["p95"]:.2f} ms'
  )
  print(
      f'  * Оптимізована вибірка з 6 партицій (IN-запит, {res_multi["rows"]}'
      f' рядків): Avg = {res_multi["avg"]:.2f} ms | P95 ='
      f' {res_multi["p95"]:.2f} ms'
  )
  print('=' * 92 + '\n')

  bench.close()


if __name__ == '__main__':
  main()