#chuyen tu consumer server den topic local
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pymongo.errors import DuplicateKeyError
from pymongo import MongoClient
import json
import time
#doc du lieu tu topic server(consumer) và ghi vào topic(producer) trên local trong 2 phut

BOOTSTRAP_SERVER = "46.202.167.130:9094"
BOOTSTRAP_LOCAL = "172.30.84.149:9094"
SOURCE_TOPIC = "product_view"
TARGET_TOPIC = "product_view_mid"
NUM_PARTITIONS = 3
REPLICATION_FACTOR = 1   # Docker local thường = 1
GROUP_ID = "test-consumer-group"
USERNAME = "kafka"
PASSWORD = "UnigapKafka@2024"

RUN_SECONDS = 120        # 2 phút
BATCH_SIZE = 500
FLUSH_INTERVAL = 2
# ===== MongoDB config =====
MONGO_URI = "mongodb://172.30.84.149:27017"
DB_NAME = "kafka_project_unigap"
COLLECTION_NAME = "messages"

def create_topic_local():
    admin = KafkaAdminClient(
    bootstrap_servers=BOOTSTRAP_LOCAL,
    security_protocol="SASL_PLAINTEXT",
    sasl_mechanism="PLAIN",
    sasl_plain_username=USERNAME,
    sasl_plain_password=PASSWORD,
    )

    topic = NewTopic(
        name=TARGET_TOPIC,
        num_partitions=NUM_PARTITIONS,
        replication_factor=REPLICATION_FACTOR
    )

    try:
        admin.create_topics([topic])
        print(f"✅ Topic '{TARGET_TOPIC}' created successfully")

    except TopicAlreadyExistsError:
        print(f"⚠️ Topic '{TARGET_TOPIC}' already exists")

    finally:
        admin.close()


def streaming_topicServer_to_topicLocal():
    start_time = time.time()
    last_flush = time.time()
    buffer = []

    consumer = KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=[BOOTSTRAP_SERVER],
        group_id="remote-to-local-group",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME,
        sasl_plain_password=PASSWORD,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_LOCAL],
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME,
        sasl_plain_password=PASSWORD,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    print("Streaming REMOTE → LOCAL started")

    try:
        for msg in consumer:
            if time.time() - start_time > RUN_SECONDS:
                print(" Time limit reached")
                break

            processed = {
                **msg.value,
                "processed_at": time.time()
            }
            buffer.append(processed)

            if len(buffer) >= BATCH_SIZE or time.time() - last_flush >= FLUSH_INTERVAL:
                for item in buffer:
                    producer.send(TARGET_TOPIC, value=item)

                producer.flush()
                print(f"📤 Sent {len(buffer)} records to local topic")

                buffer.clear()
                last_flush = time.time()

    finally:
        consumer.close()
        producer.close()
        print("Remote → Local streaming stopped")


def load_topicLocal_to_mongodb():
    mongo = MongoClient(MONGO_URI)
    collection = mongo[DB_NAME][COLLECTION_NAME]

    consumer = KafkaConsumer(
        TARGET_TOPIC,
        bootstrap_servers=[BOOTSTRAP_LOCAL],
        group_id="local-to-mongo-group",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=USERNAME,
        sasl_plain_password=PASSWORD,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    print("Streaming LOCAL → MongoDB started")

    try:
        for msg in consumer:
            doc = msg.value

            if "_id" not in doc:
                print("Missing _id, skip")
                continue

            try:
                collection.insert_one(doc)
                print(f"Inserted _id={doc['_id']}")
            except DuplicateKeyError:
                print(f"Duplicate _id={doc['_id']} → skipped")

    finally:
        consumer.close()
        mongo.close()
        print("Local → MongoDB stopped")


if __name__ == "__main__":
    create_topic_local()
    streaming_topicServer_to_topicLocal()
    load_topicLocal_to_mongodb()



