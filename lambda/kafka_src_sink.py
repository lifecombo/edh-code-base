from kafka import KafkaProducer, KafkaConsumer
import json
import os

class KafkaClient:

    def __init__(self, kafka_broker):
        
        self.kafka_broker = kafka_broker
        self.KAFKAREPLICATION = os.environ.get("edh_KafkaTopicsReplication")
        self.APIVERSION = os.environ.get("edh_KafkaApiVersion")
        self.PARTITIONNUM = os.environ.get("KafkaTopicPartitionNum")
        self.CLIENTID = os.environ.get("edh_KafkaClientId")
        self.GROUPID = os.environ.get("edh_KafkaGroupId")

        # Normalize kafka_broker into a flat list of host:port strings
        brokers = []
        if isinstance(kafka_broker, (list, tuple)):
            # Handle a list/tuple which may itself contain comma-separated strings
            for b in kafka_broker:
                if isinstance(b, str):
                    brokers.extend(
                        [host.strip() for host in b.split(",") if host.strip()]
                    )
                else:
                    brokers.append(str(b))
        elif isinstance(kafka_broker, str):
            # Single comma-separated string from MSKURL
            brokers = [host.strip() for host in kafka_broker.split(",") if host.strip()]
        else:
            # Fallback – coerce to string
            brokers = [str(kafka_broker)]

        self.bootstrap_servers = brokers
        
        self.api_version = tuple(map(int, self.APIVERSION.split("."))) if self.APIVERSION else None
        self.group_id = self.GROUPID

    # Write a message to a Kafka topic
    def write_message(self, topic_name, payload):
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            api_version=self.api_version,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        future = producer.send(topic_name, value=payload)
        producer.flush()
        producer.close()

        return {
            "status": "success",
            "topic": topic_name,
            "metadata": str(future),
        }

    # Read messages from a Kafka topic
    def read_messages(self, topic_name, timeout_ms=5000, max_records=10):
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=self.bootstrap_servers,
            api_version=self.api_version,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )

        messages = []
        polled = consumer.poll(timeout_ms=timeout_ms, max_records=max_records)

        for tp, records in polled.items():
            for record in records:
                messages.append(
                    {
                        "topic": record.topic,
                        "partition": record.partition,
                        "offset": record.offset,
                        "timestamp": record.timestamp,
                        "value": record.value,
                    }
                )

        consumer.close()
        return messages
