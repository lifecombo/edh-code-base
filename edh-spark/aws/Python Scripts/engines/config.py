'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Config resolution + shared Spark helpers for the generic engine.

Resolution precedence (highest first):
    1. CLI args (argparse)
    2. driverEnv env vars (spark.emr-serverless.driverEnv.* land in the driver env)
    3. conf.json defaults (read from S3 via --conf-bucket/--conf-key)

This replaces the hardcoded `s3://sce-nonprod-edh-deployment-s3/...` conf/checkpoint
paths that used to live inside each engine.
'''

import json
import os

import boto3
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType, DoubleType,
)


# Map config type names to Spark types (shared by classification/validation/persistence).
TYPE_MAPPING = {
    "string": StringType(),
    "int": IntegerType(),
    "double": DoubleType(),
    "timestamp": TimestampType(),
}


def load_conf_json(bucket, key, region=None):
    """Read conf.json from S3. Bucket/key come from parameters, never hardcoded."""
    if not bucket or not key:
        raise ValueError(
            "conf location missing: pass --conf-bucket/--conf-key (or CONF_BUCKET/CONF_KEY env)"
        )
    client = boto3.client("s3", region_name=region) if region else boto3.client("s3")
    obj = client.get_object(Bucket=bucket, Key=key)
    return json.loads(obj["Body"].read())


def require(value, name):
    """Fail fast with a clear message when a required parameter is unresolved."""
    if value in (None, ""):
        raise ValueError(
            f"Missing required parameter '--{name}' (no CLI value, env var, or conf.json default)"
        )
    return value


def _env(name):
    val = os.environ.get(name)
    return val if val not in (None, "") else None


def _pick(cli_val, env_key, default=None):
    if cli_val not in (None, ""):
        return cli_val
    env_val = _env(env_key) if env_key else None
    if env_val is not None:
        return env_val
    return default


def _parse_output_topics(raw):
    """Accept either a JSON object or a `good=...,bad=...` string of topic overrides."""
    if not raw:
        return {}
    raw = raw.strip()
    if raw.startswith("{"):
        return json.loads(raw)
    result = {}
    for part in raw.split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            result[k.strip()] = v.strip()
    return result


class EngineConfig:
    """Resolved, per-run configuration for one engine invocation."""

    def __init__(self, args, conf):
        self.conf = conf
        kafka = conf.get("kafka", {})
        psql = conf.get("psql", {})

        self.engine = args.engine
        self.bootstrap_server = kafka.get("bootstrap_server")
        self.kafka_security_protocol = _pick(
            getattr(args, "kafka_security_protocol", None),
            "KAFKA_SECURITY_PROTOCOL",
            kafka.get("security_protocol", "PLAINTEXT"),
        )
        self.kafka_sasl_mechanism = _pick(
            getattr(args, "kafka_sasl_mechanism", None),
            "KAFKA_SASL_MECHANISM",
            kafka.get("sasl_mechanism"),
        )

        self.ruleset_id = _pick(args.ruleset_id, "RULESET_ID")
        if self.ruleset_id is not None:
            self.ruleset_id = int(self.ruleset_id)

        self.input_topic = _pick(args.input_topic, "INPUT_TOPIC", kafka.get("input_topic"))
        self.ruleset_standard = _pick(args.ruleset_standard, "RULESET_STANDARD")

        # Optional overrides for good/bad/flag/estimation topics.
        self.output_topics = _parse_output_topics(_pick(args.output_topics, "OUTPUT_TOPICS"))

        # Per-run checkpoint; default to the engine-specific conf value if present.
        self.checkpoint_location = _pick(
            args.checkpoint_location,
            "CHECKPOINT_LOCATION",
            kafka.get(f"{self.engine}_checkpoint"),
        )

        self.secret_name = _pick(args.secret_name, "SECRET_NAME", psql.get("secret_name"))
        self.region = _pick(
            args.region, "REGION", psql.get("region_name") or psql.get("region") or "us-west-2"
        )
        self.db_schema = _pick(args.db_schema, "DB_SCHEMA", psql.get("db_schema"))
        self.driver = psql.get("driver", "org.postgresql.Driver")

    def topic(self, override_key, conf_key=None):
        """Resolve a good/bad/flag/estimation topic: override wins, else conf kafka.*."""
        if override_key in self.output_topics:
            return self.output_topics[override_key]
        return self.conf.get("kafka", {}).get(conf_key or override_key)


# MSK IAM auth constants (Spark Kafka connector + aws-msk-iam-auth JAR).
_MSK_IAM_JAAS = "software.amazon.msk.auth.iam.IAMLoginModule required;"
_MSK_IAM_CALLBACK = "software.amazon.msk.auth.iam.IAMClientCallbackHandler"


def kafka_options(cfg):
    """Build Spark Kafka connector options from resolved engine config."""
    bootstrap = require(cfg.bootstrap_server, "conf kafka.bootstrap_server")
    opts = {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": cfg.kafka_security_protocol or "PLAINTEXT",
    }
    protocol = (cfg.kafka_security_protocol or "PLAINTEXT").upper()
    if protocol in ("SASL_SSL", "SASL_PLAINTEXT"):
        opts["kafka.sasl.mechanism"] = cfg.kafka_sasl_mechanism or "AWS_MSK_IAM"
        opts["kafka.sasl.jaas.config"] = _MSK_IAM_JAAS
        opts["kafka.sasl.client.callback.handler.class"] = _MSK_IAM_CALLBACK
    elif protocol == "SSL":
        pass  # TLS-only; broker certs are Amazon-trusted.
    return opts


def apply_kafka_options(builder, cfg):
    """Apply Kafka connector options to a Spark readStream/write builder."""
    for key, value in kafka_options(cfg).items():
        builder = builder.option(key, value)
    return builder


# --------------------------------------------------------------------------- #
# Shared Spark helpers (used by classification and validation)
# --------------------------------------------------------------------------- #

def create_schema(spark, schema_conf, file_path=None):
    """Build a Spark StructType from a {col: type} conf dict.

    When file_path is given, column order is taken from the CSV header (rules files).
    """
    if file_path is None:
        return StructType([
            StructField(col_name, TYPE_MAPPING[col_type], True)
            for col_name, col_type in schema_conf.items()
        ])

    column_order = spark.read.option("header", "true").csv(file_path).columns
    return StructType([
        StructField(col_name, TYPE_MAPPING[schema_conf[col_name]], True)
        for col_name in column_order
    ])


def read_csv_with_schema(spark, path, schema, quote_handling=False):
    reader = spark.read.option("header", "true")
    if quote_handling:
        reader = reader.option("quote", '"').option("escape", '"')
    return reader.schema(schema).csv(path)


def fetch_rules_from_s3(spark, conf, rules_schema, rulelist_schema, ruleset_schema):
    rules = conf["rules"]
    df_rules = read_csv_with_schema(spark, rules["rules_file"], rules_schema, quote_handling=True)
    df_rules_list = read_csv_with_schema(spark, rules["rules_list_file"], rulelist_schema)
    df_rules_set = read_csv_with_schema(spark, rules["rules_set_file"], ruleset_schema)
    return df_rules_list.cache(), df_rules_set.cache(), df_rules.cache()


def build_rules_schemas(spark, conf, kafka_schema_conf):
    rules = conf["rules"]
    return {
        "kafka": create_schema(spark, kafka_schema_conf),
        "rules": create_schema(spark, rules["rules_schema"], rules["rules_file"]),
        "rulelist": create_schema(spark, rules["rules_list_schema"], rules["rules_list_file"]),
        "ruleset": create_schema(spark, rules["rule_set_schema"], rules["rules_set_file"]),
    }


def build_rules_dict(df_rules_list, df_rules_set, df_rules):
    """{ruleset_id: ordered rules DataFrame}. Shared by classification & validation."""
    from pyspark.sql.functions import col

    combined = (
        df_rules_list
        .join(df_rules_set, on="ruleset_id", how="inner")
        .join(df_rules, on="rule_id", how="inner")
    )
    columns = [
        'rule_id', 'rule', 'passed_message', 'failed_message',
        'rule_priority', 'sub_ruleset', 'dataframe_name',
    ]
    rule_dict = {}
    for row in df_rules_set.select("ruleset_id").collect():
        rulesetid = row.ruleset_id
        rule_dict[rulesetid] = (
            combined
            .filter(col("ruleset_id") == rulesetid)
            .select(columns)
            .orderBy(col("rule_priority").asc())
        )
    return rule_dict


def get_secrets(secret_name, region_name):
    """Fetch DB credentials from Secrets Manager."""
    client = boto3.client("secretsmanager", region_name=region_name)
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])
