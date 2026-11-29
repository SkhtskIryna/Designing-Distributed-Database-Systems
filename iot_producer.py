import time
import json
import random
from confluent_kafka import Producer

KAFKA_BROKERS = 'localhost:9092'
TOPIC_RAW = 'smartgrid.meters.raw'

DISTRICTS = ['Сихівський', 'Галицький', 'Франківський', 'Шевченківський']
METERS = ['METER_LV_0001', 'METER_LV_0002', 'METER_LV_0003', 'METER_LV_0004']


def run_producer():
    print(f"[*] Ініціалізація транзакційного продюсера Kafka ({KAFKA_BROKERS})...")
    producer = Producer({
        'bootstrap.servers': KAFKA_BROKERS,
        'client.id': 'lviv-iot-simulator',
        'acks': 'all',
        'enable.idempotence': True,
        'transactional.id': 'lviv-iot-producer-tx-1',
        'max.in.flight.requests.per.connection': 5
    })

    producer.init_transactions()
    print("[*] Транзакції ініціалізовано. Старт генерації телеметрії...")

    for cycle in range(1, 4):
        print(f"\n--- [ХВИЛЯ СПОЖИВАННЯ #{cycle}]: Генерація активних сесій ---")
        for step in range(8):
            # Відкриття транзакції на пакет телеметрії
            producer.begin_transaction()
            try:
                for meter_id in METERS:
                    district = DISTRICTS[METERS.index(meter_id)]
                    is_commercial = meter_id in ['METER_LV_0002', 'METER_LV_0004']
                    base_power = random.uniform(8.0, 18.0) if is_commercial else random.uniform(2.0, 8.5)

                    voltage = round(random.gauss(222, 3), 1)
                    frequency = round(random.gauss(50.0, 0.08), 3)

                    # Періодичний пік навантаження + генерація аномалій для тесту
                    if random.random() < 0.25:
                        base_power *= 2.3  # Різкий стрибок потужності (POWER_SPIKE)
                    if cycle == 2 and step == 3 and meter_id == 'METER_LV_0001':
                        voltage = 185.0    # Аномальне падіння напруги (VOLTAGE_DEVIATION)
                    if cycle == 2 and step == 5 and meter_id == 'METER_LV_0003':
                        frequency = 49.15  # Критичне просідання частоти (FREQUENCY_DROP)

                    reading = {
                        'meter_id': meter_id,
                        'district': district,
                        'timestamp': int(time.time() * 1000),
                        'active_power_kw': round(base_power, 2),
                        'reactive_power_kvar': round(base_power * random.uniform(0.18, 0.28), 2),
                        'voltage': voltage,
                        'frequency': frequency,
                        'power_factor': round(random.uniform(0.90, 0.98), 2),
                        'tariff_zone': 'PEAK' if step >= 4 else 'DAY'
                    }

                    producer.produce(
                        TOPIC_RAW,
                        key=meter_id.encode('utf-8'),
                        value=json.dumps(reading).encode('utf-8')
                    )

                # Атомарна фіксація всього пакету в Kafka
                producer.commit_transaction()
                print(f" -> [TX COMMIT] Відправлено пакет телеметрії (крок {step + 1}/8)")
            except Exception as e:
                producer.abort_transaction()
                print(f" -> [TX ABORT] Помилка відправки пакету: {e}")

            time.sleep(1)

        print("[*] Пауза активності для закриття сесійного вікна (GAP timeout)...")
        time.sleep(12)

    print("[+] Генерацію тестових даних завершено!")


if __name__ == '__main__':
    run_producer()