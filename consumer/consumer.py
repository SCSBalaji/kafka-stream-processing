# Import Libraries
import time
import json
import logging
import socket

from psycopg2.extras import execute_values
from psycopg2.pool import SimpleConnectionPool
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata

# Constants
BATCH_SIZE = 500
BATCH_FLUSH_INTERVAL = 5
KAFKA_BROKER_URL = ['broker:9092', 'kafka-broker-2:9092', 'kafka-broker-3:9092']
KAFKA_TOPIC = 'kafka-topic-postgress'
KAFKA_CONSUMER_GROUP_ID = 'iot-consumer-group'

POSTGRES_HOST = 'postgres'
POSTGRES_DB = 'postgres'
POSTGRES_USER = 'postgres_user'
POSTGRES_PASSWORD = 'secret'

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        # logging.FileHandler('/app/logs/consumer.log', mode='a'),
        logging.StreamHandler()
    ]
)

# Deserializer
def deserializer(value):
    if value is None:
        return

    try:
        return json.loads(value.decode('utf-8'))
    except:
        logging.error('Unable to decode')
        return None

# Kafka Consumer
consumer = None
pool = None
max_retries = 10
retry_delay = 5

for i in range(max_retries):
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BROKER_URL,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            group_id=KAFKA_CONSUMER_GROUP_ID,
            value_deserializer=deserializer
        )
        logging.info(f'Attempt {i+1}: Kafka Consumer initialized successfully!')
        break
    except Exception as e:
        logging.warning(f'Attempt {i+1}: Error initializing consumer: {e}. Retrying in {retry_delay} seconds...')
        time.sleep(retry_delay)

# Postgres
for i in range(max_retries):
    try:
        pool = SimpleConnectionPool(
            minconn=1, maxconn=1,
            application_name=f"iot-consumer-{socket.gethostname()}",
            host=POSTGRES_HOST,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
        logging.info(f"Attempt {i+1}: PostgreSQL pool ready (max=1)")
        break
    except Exception as e:
        logging.warning(e)
        time.sleep(retry_delay)

if consumer is None:
    raise RuntimeError("Kafka consumer initialization failed")
if pool is None:
    raise RuntimeError("PostgreSQL connection failed")

def insert_batch(batch):
    if not batch:
        return

    values = [
        (
            data['ts'],
            data['device'],
            data['co'],
            data['humidity'],
            data['light'],
            data['lpg'],
            data['motion'],
            data['smoke'],
            data['temp']
        )
        for data in batch
    ]
    conn = pool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO telemtry_data
                    (ts, device, co, humidity, light, lpg, motion, smoke, temp)
                    VALUES %s
                    ON CONFLICT (ts, device) DO NOTHING
                    """,
                    values,
                    page_size=BATCH_SIZE
                )
                inserted = cur.rowcount
        logging.info("Batch committed: processed=%d inserted=%d", len(batch), inserted)
    finally:
        pool.putconn(conn, close=bool(conn.closed))

def kafka_consumer():
    batch = []
    pending_offsets = {}
    last_flush = time.monotonic()
    try:
        while True:
            records = consumer.poll(
                timeout_ms=1000,
                max_records=BATCH_SIZE - len(batch)
            )
            for topic_partition,messages in records.items():
                for message in messages:
                    if message.value is not None:
                        batch.append(message.value)

                        pending_offsets[topic_partition] = OffsetAndMetadata(
                            message.offset + 1,
                            '',
                            -1
                        )

            current_time = time.monotonic()
            batch_full = len(batch) >= BATCH_SIZE
            time_expired = (batch and current_time - last_flush >= BATCH_FLUSH_INTERVAL)

            if batch_full or time_expired:
                insert_batch(batch)
                consumer.commit(offsets=pending_offsets)
                logging.info(f"Processed {len(batch)} records and committed: {len(pending_offsets)} partition offsets")
                batch.clear()
                pending_offsets.clear()
                last_flush = time.monotonic()

    except KeyboardInterrupt:
        logging.info("Consumer shutdown requested.")

    finally:
        try:
            if batch:
                insert_batch(batch)
                consumer.commit(offsets=pending_offsets)
                logging.info(f"Final batch persisted and committed: {len(batch)} records")
                batch.clear()
        except Exception as e:
            logging.exception(f"Final batch processing failed; offsets not committed: {e}")
        finally:
            pool.closeall()
            consumer.close()
            logging.info("Consumer shutdown completed.")

if __name__ == "__main__":
    kafka_consumer()