import os
import json
from kafka_src_sink import KafkaClient
from S3_src_sink import S3Manager
from psql_src_sink import PostgresClient


def build_client(name: str):
    """
    Use eval in a controlled way to build the right client instance.

    name: "S3" or "KAFKA" or "PSQL"
    """
    if name == "S3":
        return eval("S3Manager()")
    elif name == "KAFKA":
        BOOTSTRAP_SERVERS = os.environ.get('edh_KafkaClusterUrl')
        kafka_broker = BOOTSTRAP_SERVERS
        return eval("KafkaClient(kafka_broker=kafka_broker)")
    elif name == "PSQL":
        # PostgresClient reads its configuration (secret name, service, region)
        # from environment variables by default.
        return eval("PostgresClient()")
    else:
        raise ValueError(f"Unsupported system: {name}")
        
def read_from_source(source_name: str):
    """
    Read data from the system defined by edh_FlowSource env var.
    Returns a Python object that can be written to S3, Kafka, or PSQL.
    """
    client = build_client(source_name)

    if source_name == "S3":
        bucket = os.environ["edh_SourceS3Bucket"]
        key = os.environ["edh_SourceS3Key"]
        content = client.read_object(bucket, key)
        try:
            return json.loads(content)
        except json.JSONDecodeError:
            
            return content

    elif source_name == "KAFKA":
        topic = os.environ["edh_SourceKafkaTopic"]
        messages = client.read_messages(topic)
       
        return [m["value"] for m in messages]

    elif source_name == "PSQL":
        # Read from PostgreSQL using a configured SELECT query.
        query = os.environ.get("edh_PsqlSourceQuery")
        if not query:
            raise ValueError("edh_PsqlSourceQuery environment variable must be set for edh_FlowSource=PSQL")
        rows = client.read_rows(query)
        return rows

    else:
        raise ValueError(f"Unsupported edh_FlowSource: {source_name}")


def write_to_sink(sink_name: str, data):
    """
    Write data to the system defined by edh_FlowSink env var.
    """
    client = build_client(sink_name)

    if sink_name == "S3":
        bucket = os.environ["edh_SinkS3Bucket"]
        key = os.environ["edh_SinkS3Key"]
        # always write JSON string to S3 for consistency
        payload_str = json.dumps(data)
        client.write_object(bucket, key, payload_str)
        return {
            "target": "S3",
            "bucket": bucket,
            "key": key,
            "records": len(data) if isinstance(data, list) else 1,
        }

    elif sink_name == "KAFKA":
        topic = os.environ["edh_SinkKafkaTopic"]

        
        if isinstance(data, list):
            count = 0
            for record in data:
                client.write_message(topic, record)
                count += 1
        else:
            client.write_message(topic, data)
            count = 1

        return {
            "target": "KAFKA",
            "topic": topic,
            "records": count,
        }

    elif sink_name == "PSQL":
        # Write records into PostgreSQL table.
        table = os.environ.get("edh_PsqlSinkTable")
        if not table:
            raise ValueError("edh_PsqlSinkTable environment variable must be set for edh_FlowSink=PSQL")

        # Normalize data to a list of dicts
        if isinstance(data, dict):
            records = [data]
        else:
            records = list(data) if data is not None else []

        if not records:
            return {
                "target": "PSQL",
                "table": table,
                "records": 0,
            }

        written = client.write_rows(table, records)

        return {
            "target": "PSQL",
            "table": table,
            "records": written,
        }

    else:
        raise ValueError(f"Unsupported edh_FlowSink: {sink_name}")


def lambda_handler(event, context):
    """
    Generic lambda that reads from edh_FlowSource and writes to edh_FlowSink.

    Env vars:
      edh_FlowSource: "S3" or "KAFKA" or "PSQL"
      edh_FlowSink:   "S3" or "KAFKA" or "PSQL"

      For S3 source:
        edh_SourceS3Bucket
        edh_SourceS3Key

      For S3 sink:
        edh_SinkS3Bucket
        edh_SinkS3Key

      For Kafka:
        MSKURL                 # comma-separated bootstrap servers
        edh_SourceKafkaTopic
        edh_SinkKafkaTopic

      For PostgreSQL (via AWS Secrets Manager):
        # Common:
        PSQL_SECRET_NAME       # secret containing host, port, username, password, dbname
        PSQL_SECRET_SERVICE    # optional, defaults to "secretsmanager"
        PSQL_SECRET_REGION     # optional, defaults to "us-west-2"

        # edh_FlowSource = "PSQL":
        edh_PsqlSourceQuery      # SELECT statement to read rows

        # edh_FlowSink = "PSQL":
        edh_PsqlSinkTable        # fully-qualified target table name (e.g. schema.table)
    """
    if os.environ['edh_FlowSource'] !="NONE" :source=os.environ['edh_FlowSource']
    if os.environ['edh_FlowSink']:sink = os.environ['edh_FlowSink']

    #if not source or not sink:
    #    raise ValueError("edh_FlowSource and edh_FlowSink environment variables must be set")

    # optional: block same source and sink if you want
    #if source == sink:
    #    raise ValueError("edh_FlowSource and edh_FlowSink cannot be the same in this generic handler")

    # 1. read from source
    data = read_from_source(source)

    # 2. write to sink
    result = write_to_sink(sink, data)

    # 3. return a simple status
    return {
        "status": "ok",
        "source": source,
        "sink": sink,
        "detail": result,
    }
