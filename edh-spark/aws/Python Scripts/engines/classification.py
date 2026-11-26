'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Classification engine (refactored from classificationEngine_v1.py).

Reads data from the input topic, derives the interval rules associated with the
passed ruleset id, and splits the stream into interval-based topics
(one per distinct `dataframe_name`).
'''

from pyspark.sql.functions import col, from_json, date_format

from . import config as cfgmod


def _interval_rules_for(rules_dict, ruleset_id):
    """Return the interval-rules DataFrame reachable from ruleset_id via sub_ruleset."""
    rows = rules_dict[ruleset_id].collect()
    df_interval_rules = None
    for record in rows:
        sub_ruleset = int(record['sub_ruleset'])
        # sub_ruleset != 0 points at the interval ruleset holding the split rules.
        if sub_ruleset != 0:
            df_interval_rules = rules_dict.get(sub_ruleset)
    return df_interval_rules


def _distinct_output_topics(interval_rules):
    """Distinct dataframe_name values = the topics classification will write to."""
    if interval_rules is None:
        return []
    topics = []
    for row in interval_rules.select("dataframe_name").distinct().collect():
        name = row["dataframe_name"]
        if name:
            topics.append(name.strip('"'))
    return topics


def run(spark, cfg):
    conf = cfg.conf
    input_topic = cfgmod.require(cfg.input_topic, "input-topic")
    ruleset_id = cfgmod.require(cfg.ruleset_id, "ruleset-id")
    checkpoint = cfgmod.require(cfg.checkpoint_location, "checkpoint-location")

    print(f"[classification] ruleset_id={ruleset_id} input_topic={input_topic}")

    kafka_schema_conf = conf["topics"][input_topic]["schema"]
    schemas = cfgmod.build_rules_schemas(spark, conf, kafka_schema_conf)
    kafka_schema = schemas["kafka"]

    df_rules_list, df_rules_set, df_rules = cfgmod.fetch_rules_from_s3(
        spark, conf, schemas["rules"], schemas["rulelist"], schemas["ruleset"]
    )
    rules_dict = cfgmod.build_rules_dict(df_rules_list, df_rules_set, df_rules)
    interval_rules = _interval_rules_for(rules_dict, ruleset_id)

    # Fail-fast: resolve the expected output topics up front instead of failing on
    # the first Kafka write mid-stream.
    output_topics = _distinct_output_topics(interval_rules)
    if not output_topics:
        raise ValueError(
            f"No interval output topics resolved for ruleset {ruleset_id}; "
            "check the ruleset/rulelist/rules CSVs and sub_ruleset wiring."
        )
    print(f"[classification] resolved output topics: {output_topics}")

    def write_to_kafka(interval_rules_df):
        ruleset_select = """SELECT * FROM global_temp.input WHERE """
        rows_as_dicts = [row.asDict() for row in interval_rules_df.collect()]

        for record in rows_as_dicts:
            rule = record.get("rule")
            if rule is None or rule.strip() == "":
                continue
            rule_new = rule.strip('"')

            classification_rule = ruleset_select + rule_new
            print("Executing Classification Rule: ", classification_rule)
            df_name = record['dataframe_name']
            processed_data = spark.sql(classification_rule)

            if processed_data.rdd.isEmpty():
                continue

            processed_batch_updated = processed_data.withColumn(
                "msg_received_timestamp",
                date_format(col("received_timestamp"), "yyyy-MM-dd HH:mm:ss"),
            ).drop(col("received_timestamp"))
            writer = (
                processed_batch_updated
                .selectExpr("CAST(meter AS STRING) AS key", "to_json(struct(*)) AS value")
                .write.format("kafka")
            )
            cfgmod.apply_kafka_options(writer, cfg).option("topic", df_name).save()
            print('batch sent to topic: {}'.format(df_name))

    def process_batch(df, epoch_id):
        if df.rdd.isEmpty():
            print("RDD is Empty - skipping batch")
            return
        df.createOrReplaceGlobalTempView("input")
        write_to_kafka(interval_rules)

    reader = spark.readStream.format("kafka")
    kafka_df = (
        cfgmod.apply_kafka_options(reader, cfg)
        .option("subscribe", input_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df
        .selectExpr("CAST(value AS STRING)", "timestamp as received_timestamp")
        .select(
            from_json(col("value"), kafka_schema).alias("data"),
            col("received_timestamp"),
        )
        .select("data.*", "received_timestamp")
    )

    (
        parsed_df.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .start()
        .awaitTermination()
    )
