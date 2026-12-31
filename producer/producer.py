# Import Libraries
import time
import json
import logging
import pandas as pd
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

# Constants
FILE_PATH = "./dataset/iot_telemetry_data.csv"
KAFKA_BROKER_URL = ['broker:9092', 'broker2:9092', 'broker3:9092']
KAFKA_TOPIC = 'kafka-topic-postgress'
KAFKA_ADMIN_CLIENT = 'admin-client'
PRODUCER_CLIENT_ID = 'producer'

BATCH_SIZE = 32768
LINGER_MS = 20
COMPRESSION_TYPE = 'gzip'
CHUNK_SIZE = 5000

SIMULATION_DELAY = 0

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/producer.log', mode='a'),
        logging.StreamHandler()
    ]
)

# Create Kafka Topic
def create_topic_if_not_exists():
    admin_client = KafkaAdminClient(
        bootstrap_servers=KAFKA_BROKER_URL,
        client_id=KAFKA_ADMIN_CLIENT
    )
    try:
        topics = admin_client.list_topics()
        if KAFKA_TOPIC not in topics:
            admin_client.create_topics([
                NewTopic(
                    name=KAFKA_TOPIC,
                    num_partitions=3,
                    replication_factor=3
                )
            ])
            logging.info(f"Topic {KAFKA_TOPIC} created successfully with 3 partitions.")
        else:
            logging.info(f"Topic {KAFKA_TOPIC} already exists.")

            metadata = admin_client.describe_topics([KAFKA_TOPIC])

            current_partitions = len(metadata[0]['partitions'])
            desired_partitions = 3

            if current_partitions < desired_partitions:
                from kafka.admin import NewPartitions
                admin_client.create_partitions({
                    KAFKA_TOPIC: NewPartitions(
                        total_count=desired_partitions
                    )
                })
                logging.info(f"Topic partitions increased from {current_partitions} to {desired_partitions}.")
            
            elif current_partitions > desired_partitions:
                logging.warning(f"Topic already has {current_partitions} partitions. Kafka does not support reducing partitions this way.")

            else:
                logging.info(f"Topic already has {desired_partitions} partitions.")

    finally:
        admin_client.close()

def initialize_topic_with_retry():
    for attempt in range(1, max_retries+1):
        try:
            create_topic_if_not_exists()
            logging.info("Kafka topic initialization successful.")
            return
        except KafkaError as e:
            logging.warning(f"Attempt {attempt}/{max_retries}: Topic initialization failed: {e}")
            if attempt == max_retries:
                raise
            time.sleep(retry_delay)

# Serializer
def serializer(message):
    return json.dumps(message).encode('utf-8')

# Initialize Producer
producer = None

max_retries = 10
retry_delay = 5
for i in range(max_retries):
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER_URL,
            value_serializer=serializer,
            client_id=PRODUCER_CLIENT_ID,
            # Batching
            batch_size=BATCH_SIZE,
            linger_ms=LINGER_MS,
            # Compression
            compression_type=COMPRESSION_TYPE,
            # Reliability
            acks='all',
            retries=10
        )
        logging.info(f"Attempt {i+1}: kafka producer initialized successfully.")
        break
    except Exception as e:
        logging.warning(f"Attempt {i+1}: Error initializing producer: {e}. Retrying in {retry_delay} seconds...")
        time.sleep(retry_delay)

if producer is None:
    raise RuntimeError("Unable to initialize Kafka producer")

producer_errors = []

def on_send_error(error):
    producer_errors.append(error)
    logging.error(f"Kafka delivery failed: {error}")

# Reading row-by-row simulation real-time data
def real_time_simulation(file_path=FILE_PATH):
    start_time = time.time()
    total_records = 0
    logging.info("Starting csv data ingestion...")

    for chunk in pd.read_csv(file_path, chunksize=CHUNK_SIZE):
        records = chunk.to_dict(orient='records')
        for message in records:
            try:
                future = producer.send(KAFKA_TOPIC, value=message)
                future.add_errback(on_send_error)
                total_records += 1

            except Exception as e:
                logging.error(f"Failed to queue message: {e}")

        if total_records % 5000 < len(records):
            logging.info(f"Records queued: {total_records}")

        if SIMULATION_DELAY > 0:
            time.sleep(SIMULATION_DELAY)

    logging.info("Flushing pending Kafka messages...")
    producer.flush()
    end_time = time.time()
    elapsed_time = end_time - start_time
    throughput = (
        total_records / elapsed_time
        if elapsed_time > 0 else 0
    )

    logging.info("========== PRODUCER SUMMARY ==========")
    logging.info(f"Total records queued: {total_records}")
    logging.info(f"Delivery errors: {len(producer_errors)}")
    logging.info(f"Total execution time: {elapsed_time:.2f} seconds")
    logging.info(f"Producer throughput: {throughput:.2f} records/sec")
    logging.info("======================================")

if __name__ == "__main__":
    try:
        initialize_topic_with_retry()
        real_time_simulation()
    finally:
        if producer is not None:
            producer.close()
            logging.info("Kafka producer closed.")