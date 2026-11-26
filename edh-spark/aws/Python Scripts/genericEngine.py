'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Generic engine entrypoint.

Single spark-submit target for all four edh-spark engines. The engine mode and all
runtime parameters are provided via CLI args, driverEnv env vars, or conf.json
defaults (resolved in that precedence order by engines/config.py).

Example:
    spark-submit genericEngine.py \
        --engine classification \
        --ruleset-id 1 --input-topic deviceMeterData \
        --conf-bucket my-infra-bucket --conf-key edh-spark/config/conf.json \
        --checkpoint-location s3://.../checkpoints/flow123/comp1/deviceMeterData/

Note: the sibling `engines/` package must be shipped with the job (e.g. via
`--py-files engines.zip` / `spark.submit.pyFiles`); the deployment wiring (plan
section 6) handles packaging.
'''

import argparse
import os
import sys

# Ensure the sibling engines/ package is importable when run as a spark-submit script.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from engines import config as cfgmod
from engines import classification, validation, calculation, persistence


ENGINES = {
    "classification": classification,
    "validation": validation,
    "calculation": calculation,
    "persistence": persistence,
}


def parse_args():
    p = argparse.ArgumentParser(description="EDH generic Spark engine entrypoint")
    p.add_argument("--engine", required=True, choices=sorted(ENGINES.keys()))
    p.add_argument("--ruleset-id")
    p.add_argument("--input-topic")
    p.add_argument("--ruleset-standard")
    p.add_argument("--output-topics", help="JSON object or good=..,bad=..,flag=..,estimation=..")
    p.add_argument("--conf-bucket")
    p.add_argument("--conf-key")
    p.add_argument("--checkpoint-location")
    p.add_argument("--secret-name")
    p.add_argument("--region")
    p.add_argument("--db-schema")
    return p.parse_args()


def main():
    args = parse_args()

    conf_bucket = args.conf_bucket or os.environ.get("CONF_BUCKET")
    conf_key = args.conf_key or os.environ.get("CONF_KEY")
    region = args.region or os.environ.get("REGION")

    conf = cfgmod.load_conf_json(conf_bucket, conf_key, region)
    cfg = cfgmod.EngineConfig(args, conf)

    spark = SparkSession.builder.appName(f"{args.engine.capitalize()}Job").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    ENGINES[args.engine].run(spark, cfg)


if __name__ == "__main__":
    main()
