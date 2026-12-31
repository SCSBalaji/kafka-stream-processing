# Import Libraries
import time
import json
import logging
import socket
import base64
import math
import psycopg2

from psycopg2.extras import execute_values
from psycopg2.pool import SimpleConnectionPool
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata
from kafka.consumer.subscription_state import ConsumerRebalanceListener

# Constants
BATCH_SIZE = 500
BATCH_FLUSH_INTERVAL = 5
KAFKA_BROKER_URL = ['broker:9092', 'broker2:9092', 'broker3:9092']
KAFKA_TOPIC = 'kafka-topic-postgress'
KAFKA_CONSUMER_GROUP_ID = 'iot-consumer-group'

POSTGRES_HOST = 'postgres'
POSTGRES_DB = 'postgres'
POSTGRES_USER = 'postgres_user'
import os
POSTGRES_PASSWORD = os.environ.get("DB_PASSWORD", "secret")

DLQ = KAFKA_TOPIC + '-dlq'
FIELDS = 'ts device co humidity light lpg motion smoke temp'.split()
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')


def decode(raw):
    if raw is None:
        raise ValueError('Null message')
    data = json.loads(raw.decode('utf-8'))
    if not isinstance(data, dict):
        raise ValueError('Expected a JSON object')
    for name in FIELDS:
        v = data.get(name)
        if name == 'device':
            if not isinstance(v, str) or not v.strip() or chr(0) in v:
                raise ValueError('Invalid device')
            v.encode('utf-8')
        elif name in ('light', 'motion'):
            if type(v) is not bool:
                raise ValueError('Invalid ' + name)
        elif type(v) not in (float, int) or not math.isfinite(v):
            raise ValueError('Invalid ' + name)
    return tuple(data[k] for k in FIELDS)


def persist(pool, rows):
    for attempt in range(1, 5):
        try:
            conn = pool.getconn()
            try:
                with conn:
                    with conn.cursor() as cur:
                        execute_values(cur, """
                            INSERT INTO telemtry_data
                            (ts, device, co, humidity, light, lpg, motion, smoke, temp)
                            VALUES %s ON CONFLICT (ts, device) DO NOTHING
                        """, rows, page_size=BATCH_SIZE)
                        inserted = cur.rowcount
            except Exception:
                pool.putconn(conn, close=True)
                raise
            else:
                pool.putconn(conn)
                logging.info('Batch committed: processed=%d inserted=%d', len(rows), inserted)
                return
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if attempt == 4:
                raise
            delay = 2 ** attempt
            logging.warning('DB retry %d/3 in %ds', attempt, delay)
            time.sleep(delay)


def flush(batch, pool, producer, consumer):
    rows, failed, offsets = [], [], {}
    for tp, msg in batch:
        try:
            rows.append(decode(msg.value))
        except (ValueError, OverflowError, RecursionError) as exc:
            identity = f'{tp.topic}:{tp.partition}:{msg.offset}'
            body = dict(source=identity, error=str(exc),
                        raw_base64=None if msg.value is None else
                        base64.b64encode(msg.value).decode('ascii'))
            failed.append((identity.encode(), json.dumps(body).encode()))
        offsets[tp] = OffsetAndMetadata(msg.offset + 1, '', -1)
    if rows:
        persist(pool, rows)
    futures = [producer.send(DLQ, key=k, value=v) for k, v in failed]
    for future in futures:
        future.get(timeout=30)
    consumer.commit(offsets=offsets)
    logging.info('Offsets committed: valid=%d DLQ=%d partitions=%d',
                 len(rows), len(failed), len(offsets))
    batch.clear()


class Buffer(ConsumerRebalanceListener):
    def __init__(self):
        self.batch = []

    def on_partitions_revoked(self, revoked):
        # Eager rebalancing. Discard pending work for replay from committed offsets.
        self.batch.clear()

    def on_partitions_assigned(self, assigned):
        pass


def main():
    pool = SimpleConnectionPool(1, 1, host=POSTGRES_HOST, database=POSTGRES_DB,
                                user=POSTGRES_USER, password=POSTGRES_PASSWORD,
                                connect_timeout=5, options='-c statement_timeout=15000',
                                application_name=f'iot-consumer-{socket.gethostname()}')
    logging.info('PostgreSQL pool ready (max=1)')
    producer = consumer = None
    try:
        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER_URL, acks='all',
                                 retries=3, max_block_ms=15000)
        consumer = KafkaConsumer(bootstrap_servers=KAFKA_BROKER_URL,
                                 auto_offset_reset='earliest', enable_auto_commit=False,
                                 group_id=KAFKA_CONSUMER_GROUP_ID)
        listener = Buffer()
        consumer.subscribe([KAFKA_TOPIC], listener=listener)
        batch = listener.batch
        last = time.monotonic()
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE-len(batch))
            for tp, messages in records.items():
                batch.extend((tp, msg) for msg in messages)
            if batch and (len(batch) >= BATCH_SIZE or time.monotonic()-last >= BATCH_FLUSH_INTERVAL):
                flush(batch, pool, producer, consumer)
                last = time.monotonic()
    finally:
        # Never advance offsets during error cleanup.
        if consumer is not None:
            consumer.close(autocommit=False)
        if producer is not None:
            producer.close(timeout=5)
        pool.closeall()


if __name__ == '__main__':
    main()
