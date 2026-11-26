"""Unit tests for MSK IAM Kafka connector option resolution."""

from __future__ import annotations

import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock


def _install_pyspark_stubs():
    """Allow importing engines.config without a full PySpark install."""
    if "pyspark" in sys.modules:
        return

    pyspark = types.ModuleType("pyspark")
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql_types = types.ModuleType("pyspark.sql.types")

    class _SparkType:
        pass

    pyspark_sql_types.StructType = _SparkType
    pyspark_sql_types.StructField = _SparkType
    pyspark_sql_types.StringType = _SparkType
    pyspark_sql_types.TimestampType = _SparkType
    pyspark_sql_types.IntegerType = _SparkType
    pyspark_sql_types.DoubleType = _SparkType

    pyspark.sql = pyspark_sql
    pyspark_sql.types = pyspark_sql_types
    sys.modules["pyspark"] = pyspark
    sys.modules["pyspark.sql"] = pyspark_sql
    sys.modules["pyspark.sql.types"] = pyspark_sql_types


_install_pyspark_stubs()

ENGINES_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ENGINES_DIR))

from config import apply_kafka_options, kafka_options  # noqa: E402


class _Cfg:
    def __init__(self, **kwargs):
        self.bootstrap_server = kwargs.get("bootstrap_server")
        self.kafka_security_protocol = kwargs.get("kafka_security_protocol", "PLAINTEXT")
        self.kafka_sasl_mechanism = kwargs.get("kafka_sasl_mechanism")


class KafkaOptionsTests(unittest.TestCase):
    def test_plaintext_legacy_brokers(self):
        cfg = _Cfg(
            bootstrap_server="b-1.example.com:9092,b-2.example.com:9092",
            kafka_security_protocol="PLAINTEXT",
        )
        opts = kafka_options(cfg)
        self.assertEqual(opts["kafka.security.protocol"], "PLAINTEXT")
        self.assertNotIn("kafka.sasl.mechanism", opts)

    def test_msk_iam_brokers(self):
        cfg = _Cfg(
            bootstrap_server="b-1.example.com:9098,b-2.example.com:9098",
            kafka_security_protocol="SASL_SSL",
            kafka_sasl_mechanism="AWS_MSK_IAM",
        )
        opts = kafka_options(cfg)
        self.assertEqual(opts["kafka.security.protocol"], "SASL_SSL")
        self.assertEqual(opts["kafka.sasl.mechanism"], "AWS_MSK_IAM")
        self.assertIn("IAMLoginModule", opts["kafka.sasl.jaas.config"])
        self.assertIn(
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
            opts["kafka.sasl.client.callback.handler.class"],
        )

    def test_apply_kafka_options_on_builder(self):
        cfg = _Cfg(
            bootstrap_server="b-1.example.com:9098",
            kafka_security_protocol="SASL_SSL",
            kafka_sasl_mechanism="AWS_MSK_IAM",
        )
        builder = MagicMock()
        builder.option.return_value = builder
        apply_kafka_options(builder, cfg)
        called_keys = [call.args[0] for call in builder.option.call_args_list]
        self.assertIn("kafka.bootstrap.servers", called_keys)
        self.assertIn("kafka.security.protocol", called_keys)
        self.assertIn("kafka.sasl.mechanism", called_keys)


if __name__ == "__main__":
    unittest.main()
