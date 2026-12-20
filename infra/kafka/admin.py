import argparse
import os
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


TOPICS = (
    "data.raw",
    "data.cleaned",
    "data.features",
    "events.detected",
    "agents.requests",
    "agents.results",
    "decisions",
)
PARTITIONS = 3


def create_missing(admin):
    existing = admin.list_topics(timeout=10).topics
    new = [
        NewTopic(name, num_partitions=PARTITIONS, replication_factor=1)
        for name in TOPICS if name not in existing
    ]
    if new:
        for future in admin.create_topics(new, request_timeout=15).values():
            future.result()
    print(f"Created {len(new)} topics. {len(TOPICS) - len(new)} already existed.")


def verify_topics(admin):
    topics = admin.list_topics(timeout=10).topics
    for name in TOPICS:
        topic = topics.get(name)
        if topic is None or topic.error:
            raise RuntimeError(f"{name} is unavailable")
        if len(topic.partitions) != PARTITIONS:
            raise RuntimeError(f"{name} has {len(topic.partitions)} partitions, expected {PARTITIONS}")
        if any(p.leader < 0 for p in topic.partitions.values()):
            raise RuntimeError(f"{name} has a partition without a leader")
    print(f"Verified {len(TOPICS)} topics with {PARTITIONS} partitions each.")


def round_trip(admin, config):
    name = f"benchai.test.{uuid4().hex}"
    topic = NewTopic(name, num_partitions=1, replication_factor=1)
    admin.create_topics([topic], request_timeout=15)[name].result()
    try:
        producer = Producer({**config, "enable.idempotence": True})
        producer.produce(name, key=b"test", value=b"benchai")
        if producer.flush(15):
            raise TimeoutError("Test message was not delivered")

        consumer = Consumer({**config, "group.id": name, "enable.auto.commit": False})
        try:
            consumer.assign([TopicPartition(name, 0, 0)])
            message = consumer.poll(15)
            if message is None or message.error() or message.value() != b"benchai":
                raise RuntimeError("Expected the test message at offset 0")
        finally:
            consumer.close()
    finally:
        admin.delete_topics([name], request_timeout=15)[name].result()
    print("Kafka round trip passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["init", "test"])
    args = parser.parse_args()
    config = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
    admin = AdminClient(config)
    if args.action == "init":
        create_missing(admin)
    else:
        verify_topics(admin)
        round_trip(admin, config)
