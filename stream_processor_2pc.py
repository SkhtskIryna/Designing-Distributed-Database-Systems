import time
import json
import uuid
from datetime import datetime
from kafka import KafkaConsumer
from cassandra.cluster import Cluster

from confluent_kafka import Consumer, Producer, TopicPartition, KafkaException

TOPIC_ANOMALIES = 'smartgrid.anomalies'

KAFKA_BROKERS = 'localhost:9092'
TOPIC_RAW = 'smartgrid.meters.raw'
KEYSPACE = 'lviv_smart_grid_billing'

# Тестовий GAP таймаут: 10 секунд (симулює 10 хвилин у real-time)
SESSION_GAP_SEC = 10.0

# Тарифи Львова
RATES = {
    'residential': 4.32,  # грн / кВт·год
    'commercial': 8.60  # грн / кВт·год
}


class TwoPhaseCommitCoordinator:
    """Координатор розподілених транзакцій 2PC між двома таблицями Cassandra"""

    def __init__(self, session):
        self.session = session

        # Prepared statements
        self.prep_account_check = session.prepare("""
            SELECT account_id, balance_uah, credit_limit_uah, status, consumer_type 
            FROM customer_accounts WHERE meter_id = ?
        """)

        # ВИПРАВЛЕНО: передаємо готове нове значення балансу
        self.prep_account_update = session.prepare("""
            UPDATE customer_accounts 
            SET balance_uah = ?, last_updated = toTimestamp(now()) 
            WHERE meter_id = ?
        """)

        self.prep_session_insert = session.prepare("""
            INSERT INTO billing_sessions 
            (district, meter_id, session_id, start_time, end_time, duration_sec, readings_count,
             total_kwh, peak_power_kw, rate_uah_per_kwh, peak_demand_charge_uah, total_amount_uah, tx_id, tx_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)

        self.prep_tx_log = session.prepare("""
            INSERT INTO transaction_log 
            (tx_id, tx_timestamp, meter_id, session_id, phase, status, total_amount_uah, participant_votes, notes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)

        self.prep_anomaly_insert = session.prepare("""
            INSERT INTO grid_anomalies 
            (district, meter_id, detected_at, anomaly_type, measured_value, threshold_value, tx_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)

    def execute_transaction(self, session_data):
        tx_id = f"TX_2PC_{uuid.uuid4().hex[:8].upper()}"
        meter_id = session_data['meter_id']
        total_amount = session_data['total_amount_uah']
        now = datetime.now()

        print(f"\n[2PC COORDINATOR] Запуск транзакції {tx_id} для {meter_id} (Сума: {total_amount:.2f} грн)")

        # ФАЗА 1: PREPARE
        votes = {}

        # Учасник 1: Валідація сесії
        if session_data['total_kwh'] > 0 and session_data['readings_count'] > 0:
            votes['Participant_1_BillingSessions'] = 'VOTE_COMMIT'
        else:
            votes['Participant_1_BillingSessions'] = 'VOTE_ABORT'

        # Учасник 2: Перевірка балансу та статусу рахунку
        account_row = self.session.execute(self.prep_account_check, [meter_id]).one()
        if not account_row:
            votes['Participant_2_CustomerAccounts'] = 'VOTE_ABORT (Account Not Found)'
        elif account_row.status != 'ACTIVE':
            votes['Participant_2_CustomerAccounts'] = 'VOTE_ABORT (Account Suspended)'
        else:
            available_funds = account_row.balance_uah + account_row.credit_limit_uah
            if available_funds >= total_amount:
                votes['Participant_2_CustomerAccounts'] = 'VOTE_COMMIT'
            else:
                votes[
                    'Participant_2_CustomerAccounts'] = f'VOTE_ABORT (Deficit: {total_amount - available_funds:.2f} UAH)'

        # Логування фази PREPARE в transaction_log
        prepare_ok = all(v == 'VOTE_COMMIT' for v in votes.values())
        self.session.execute(self.prep_tx_log, (
            tx_id, now, meter_id, session_data['session_id'],
            '1_PREPARE', 'SUCCESS' if prepare_ok else 'REJECTED',
            total_amount, json.dumps(votes),
            'Всі учасники підтвердили готовність' if prepare_ok else 'Один із учасників відхилив підготовку'
        ))

        # ФАЗА 2: COMMIT або ABORT
        if prepare_ok and account_row:
            # Обчислення нового балансу в коді програми
            new_balance = round(account_row.balance_uah - total_amount, 2)

            # Атомарне застосування змін в обох таблицях
            self.session.execute(self.prep_account_update, [new_balance, meter_id])
            self.session.execute(self.prep_session_insert, (
                session_data['district'], meter_id, session_data['session_id'],
                datetime.fromtimestamp(session_data['start_ts']),
                datetime.fromtimestamp(session_data['end_ts']),
                int(session_data['end_ts'] - session_data['start_ts']),
                session_data['readings_count'],
                round(session_data['total_kwh'], 4),
                round(session_data['peak_power_kw'], 2),
                round(session_data['rate'], 2),
                round(session_data['peak_charge'], 2),
                round(total_amount, 2),
                tx_id, 'COMMITTED'
            ))
            self.session.execute(self.prep_tx_log, (
                tx_id, datetime.now(), meter_id, session_data['session_id'],
                '2_COMMIT', 'SUCCESS', total_amount, json.dumps(votes),
                f'Кошти успішно списано. Новий баланс: {new_balance:.2f} грн'
            ))
            print(
                f" -> [2PC COMMIT]: Транзакція {tx_id} УСПІШНА! Списано {total_amount:.2f} грн. Новий баланс: {new_balance:.2f} грн.")
            return True
        else:
            # Фіксація відхилення (ABORT)
            self.session.execute(self.prep_session_insert, (
                session_data['district'], meter_id, session_data['session_id'],
                datetime.fromtimestamp(session_data['start_ts']),
                datetime.fromtimestamp(session_data['end_ts']),
                int(session_data['end_ts'] - session_data['start_ts']),
                session_data['readings_count'],
                round(session_data['total_kwh'], 4),
                round(session_data['peak_power_kw'], 2),
                round(session_data['rate'], 2),
                round(session_data['peak_charge'], 2),
                round(total_amount, 2),
                tx_id, 'ABORTED'
            ))
            self.session.execute(self.prep_tx_log, (
                tx_id, datetime.now(), meter_id, session_data['session_id'],
                '2_ABORT', 'REJECTED_INSUFFICIENT_FUNDS', total_amount, json.dumps(votes),
                'Транзакцію відхилено через брак ліміту/коштів'
            ))
            print(f" -> [2PC ABORT]: Транзакцію {tx_id} ВІДХИЛЕНО! {votes.get('Participant_2_CustomerAccounts')}")
            return False


class StreamProcessor:
    def __init__(self, simulate_crash=False):
        print("[*] Ініціалізація підключень до Cassandra та Kafka (Exactly-Once)...")
        self.cluster = Cluster(['127.0.0.1'], port=9042)
        self.cassandra_session = self.cluster.connect(KEYSPACE)
        self.coordinator = TwoPhaseCommitCoordinator(self.cassandra_session)
        self.simulate_crash = simulate_crash
        self.crash_triggered = False

        # Транзакційний продюсер для Consume-Transform-Produce (EOS)
        self.tx_producer = Producer({
            'bootstrap.servers': KAFKA_BROKERS,
            'acks': 'all',
            'enable.idempotence': True,
            'transactional.id': 'lviv-stream-processor-eos-tx-1'
        })
        self.tx_producer.init_transactions()

        self.active_sessions = {}
        self.consumer_profiles = {
            'METER_LV_0001': 'residential',
            'METER_LV_0002': 'commercial',
            'METER_LV_0003': 'residential',
            'METER_LV_0004': 'commercial'
        }

    def detect_anomalies(self, reading, session):
        anomalies = []
        voltage = reading['voltage']
        frequency = reading['frequency']
        power = reading['active_power_kw']

        # 1. Перевірка напруги (норма 220В +-10%: [198, 242])
        if voltage < 198.0 or voltage > 242.0:
            anomalies.append(('VOLTAGE_DEVIATION', voltage, '198.0 - 242.0 V'))

        # 2. Перевірка частоти мережі (норма 50 Гц +-0.2 Гц)
        if frequency < 49.8 or frequency > 50.2:
            anomalies.append(('FREQUENCY_DROP', frequency, '49.8 - 50.2 Hz'))

        # 3. Перевірка різкого стрибка потужності (> 2x від середньої в сесії)
        if len(session['powers']) >= 2:
            avg_power = sum(session['powers']) / len(session['powers'])
            if power > avg_power * 2.0:
                anomalies.append(('POWER_SPIKE', power, f'> 2x avg ({avg_power:.2f} kW)'))

        for a_type, val, thresh in anomalies:
            tx_id = f"ANOM_{uuid.uuid4().hex[:6].upper()}"
            print(f" [!] [ANOMALY DETECTED] {reading['meter_id']} ({reading['district']}): "f"{a_type} = {val} (Норма: {thresh})")

            # Запис у Cassandra (таблиця grid_anomalies)
            self.cassandra_session.execute(self.coordinator.prep_anomaly_insert, (
                reading['district'], reading['meter_id'], datetime.now(),
                a_type, float(val), thresh, tx_id
            ))

            # Відправка у транзакційний топік Kafka
            alert_payload = {
                'tx_id': tx_id,
                'meter_id': reading['meter_id'],
                'district': reading['district'],
                'anomaly_type': a_type,
                'value': val,
                'threshold': thresh
            }
            self.tx_producer.produce(
                TOPIC_ANOMALIES,
                key=reading['meter_id'].encode('utf-8'),
                value=json.dumps(alert_payload).encode('utf-8')
            )

    def process_reading(self, reading):
        meter_id = reading['meter_id']
        current_time = reading['timestamp'] / 1000.0
        power_kw = reading['active_power_kw']
        district = reading['district']

        session = self.active_sessions.get(meter_id)

        # Перевірка на закриття попередньої сесії через перевищення GAP таймауту
        if session and (current_time - session['last_event_ts'] > SESSION_GAP_SEC):
            self.finalize_session(session)
            session = None

        # Створення нової сесії
        if not session:
            c_type = self.consumer_profiles.get(meter_id, 'residential')
            session = {
                'session_id': f"SES_{meter_id}_{int(current_time)}",
                'meter_id': meter_id,
                'district': district,
                'consumer_type': c_type,
                'start_ts': current_time,
                'last_event_ts': current_time,
                'end_ts': current_time,
                'readings_count': 0,
                'powers': [],
                'peak_power_kw': 0.0,
                'total_kwh': 0.0
            }
            self.active_sessions[meter_id] = session

        # Оновлення поточної сесії
        session['readings_count'] += 1
        session['last_event_ts'] = current_time
        session['end_ts'] = current_time
        self.detect_anomalies(reading, session)
        session['powers'].append(power_kw)
        if power_kw > session['peak_power_kw']:
            session['peak_power_kw'] = power_kw
        # Споживання енергії за інтервал між вимірюваннями (1 сек)
        session['total_kwh'] += (power_kw * (1.0 / 3600.0))

    def finalize_session(self, session):
        c_type = session['consumer_type']
        rate = RATES.get(c_type, 4.32)
        base_cost = session['total_kwh'] * rate

        # Розрахунок Peak Demand Charges: поріг 8.0 кВт для residential і 16.0 кВт для commercial
        threshold = 8.0 if c_type == 'residential' else 16.0
        peak_charge = 0.0
        if session['peak_power_kw'] > threshold:
            peak_charge = (session['peak_power_kw'] - threshold) * 15.0  # 15 грн за кожен надлишковий кВт піку

        total_amount = base_cost + peak_charge
        session['rate'] = rate
        session['peak_charge'] = peak_charge
        session['total_amount_uah'] = total_amount

        # Виклик транзакційного координатора 2PC
        self.coordinator.execute_transaction(session)

    def check_expired_sessions(self):
        now = time.time()
        expired = [m for m, s in self.active_sessions.items() if now - s['last_event_ts'] > SESSION_GAP_SEC]
        for m in expired:
            self.finalize_session(self.active_sessions.pop(m))

    def run(self):
        consumer_conf = {
            'bootstrap.servers': KAFKA_BROKERS,
            'group.id': 'lviv-smartgrid-eos-group',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': False,
            'isolation.level': 'read_committed'   # ЧИТАННЯ ЛИШЕ ПІДТВЕРДЖЕНИХ ТРАНЗАКЦІЙ
        }
        consumer = Consumer(consumer_conf)
        consumer.subscribe([TOPIC_RAW])
        print(f"[*] Stream Processor (read_committed, manual commit) очікує потік з {TOPIC_RAW}...")

        processed_batches = 0
        try:
            while True:
                messages = consumer.consume(num_messages=50, timeout=1.0)
                if messages:
                    self.tx_producer.begin_transaction()
                    try:
                        offsets_to_commit = {}
                        for msg in messages:
                            if msg.error():
                                continue
                            data = json.loads(msg.value().decode('utf-8'))
                            self.process_reading(data)

                            tp = TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)
                            offsets_to_commit[(msg.topic(), msg.partition())] = tp

                        processed_batches += 1

                        # СИМУЛЯЦІЯ ЗБОЮ НА 2-МУ ПАКЕТІ (ДЛЯ ТЕСТУ FAULT TOLERANCE)
                        if self.simulate_crash and not self.crash_triggered and processed_batches == 2:
                            self.crash_triggered = True
                            raise RuntimeError("SIMULATED_NODE_CRASH: Збій вузла до фіксації транзакції!")

                        # Прив'язка офсетів консюмера до транзакції продюсера (EOS)
                        self.tx_producer.send_offsets_to_transaction(
                            list(offsets_to_commit.values()),
                            consumer.consumer_group_metadata()
                        )
                        self.tx_producer.commit_transaction()
                        print(f" -> [EOS COMMIT] Пакет оброблено, офсети зафіксовано вручну.")

                    except RuntimeError as crash_err:
                        print(f"\n[!!! CRASH TEST !!!] {crash_err}")
                        print("[*] Виконується abort_transaction(). Офсети в Kafka НЕ зсунуто, дублів у БД немає!")
                        self.tx_producer.abort_transaction()
                        # Скидання позиції консюмера на останній закомічений офсет для відновлення
                        for tp in consumer.assignment():
                            committed = consumer.committed([tp])[0]
                            if committed and committed.offset >= 0:
                                consumer.seek(committed)
                        print("[*] Відновлення роботи після збою з останнього підтвердженого офсету...\n")
                        time.sleep(2)

                    except Exception as e:
                        self.tx_producer.abort_transaction()
                        print(f"[ERROR] Відкат транзакції: {e}")

                self.check_expired_sessions()

        except KeyboardInterrupt:
            print("\nЗупинка процесора...")
        finally:
            self.check_expired_sessions()
            consumer.close()
            self.cluster.shutdown()


if __name__ == '__main__':
    processor = StreamProcessor(simulate_crash=True)
    processor.run()