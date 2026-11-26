'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Persistence engine (REWRITE).

Previously a standalone kafka-python + psycopg2 poll loop. It is now a Spark
structured-streaming job (Kafka source -> foreachBatch -> JDBC write) so all four
engines launch uniformly on EMR Serverless.

The target table is `<db_schema>.<input_topic>`. Spark's JDBC writer creates the
table from the DataFrame schema on first append if it does not already exist.
'''

from pyspark.sql.functions import col, from_json

from . import config as cfgmod


def _jdbc_conn(creds):
    """Support both secret shapes: {jdbc_url, db_user, db_pwd} or {DBHOST, DBPORT, ...}."""
    if creds.get("jdbc_url"):
        jdbc_url = creds["jdbc_url"]
        user = creds.get("db_user") or creds.get("DBUSER")
        password = creds.get("db_pwd") or creds.get("DBPWD")
    else:
        jdbc_url = f"jdbc:postgresql://{creds['DBHOST']}:{creds['DBPORT']}/{creds['DBNAME']}"
        user = creds["DBUSER"]
        password = creds["DBPWD"]
    return jdbc_url, user, password


def run(spark, cfg):
    conf = cfg.conf
    input_topic = cfgmod.require(cfg.input_topic, "input-topic")
    checkpoint = cfgmod.require(cfg.checkpoint_location, "checkpoint-location")
    db_schema = cfgmod.require(cfg.db_schema, "db-schema")
    secret_name = cfgmod.require(cfg.secret_name, "secret-name")
    region = cfgmod.require(cfg.region, "region")

    table = f"{db_schema}.{input_topic}"
    print(f"[persistence] input_topic={input_topic} target_table={table}")

    creds = cfgmod.get_secrets(secret_name, region)
    jdbc_url, db_user, db_password = _jdbc_conn(creds)

    schema_conf = conf["topics"][input_topic]["schema"]
    kafka_schema = cfgmod.create_schema(spark, schema_conf)

    def process_batch(df, epoch_id):
        if df.rdd.isEmpty():
            print("RDD is Empty - skipping batch")
            return
        (
            df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table)
            .option("user", db_user)
            .option("password", db_password)
            .option("driver", cfg.driver)
            .mode("append")
            .save()
        )
        print('batch written to table: {}'.format(table))

    reader = spark.readStream.format("kafka")
    parsed_df = (
        cfgmod.apply_kafka_options(reader, cfg)
        .option("subscribe", input_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), kafka_schema).alias("data"))
        .select("data.*")
    )

    (
        parsed_df.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .start()
        .awaitTermination()
    )
