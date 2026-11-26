'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Validation engine (refactored from validationEngine_v1.py).

Reads data from an input interval topic, applies the validation rules of the
passed ruleset id, and splits data into good / bad / flag (missing) topics.
'''

import time
from datetime import datetime, timedelta

from pyspark.sql.functions import col, from_json, date_format, regexp_replace
from pyspark.sql.types import TimestampType, DoubleType, IntegerType, StringType

from . import config as cfgmod


def _interval_topic_check(conf_val, topic_val):
    if conf_val == topic_val:
        return True
    # Interval topic can be 'odd' or 'even'; the schema is the same for both.
    if {conf_val, topic_val} <= {"odd", "even"}:
        return True
    return False


def _get_topic_conf(conf, topic_name):
    """Match an interval topic name (minus its trailing index) to a conf topic."""
    topics = conf["topics"]
    topic_parts = topic_name.rstrip("0123456789").split("_")

    for key, value in topics.items():
        key_parts = key.split("_")
        if len(key_parts) != len(topic_parts):
            continue
        if all(_interval_topic_check(k, t) for k, t in zip(key_parts, topic_parts)):
            return value

    raise KeyError(f"No config for {topic_name}")


def _createSqlByRuleset(rules_dict, ruleset_id):
    """Combined validation WHERE clause: rule1 OR rule2 OR ..."""
    ruleset_select = """SELECT global_temp.rule_data.* FROM global_temp.rule_data """
    rows = rules_dict[ruleset_id].collect()

    for record in rows:
        rule = record["rule"]
        if rule is None or rule.strip() == "":
            continue
        rule_new = rule.strip('"')
        if "WHERE" in ruleset_select:
            ruleset_select = ruleset_select + " \nOR " + " (" + rule_new + ") "
        else:
            ruleset_select = ruleset_select + " WHERE " + " (" + rule_new + ") "

    return ruleset_select


def _createSqlByRulesetWithFailReason(rules_dict, ruleset_id):
    """UNION query tagging each failing row with Quality/RuleID/FailReason."""
    failed_ruleset_select = ""
    rows = rules_dict[ruleset_id].collect()

    for count, record in enumerate(rows):
        rule = record["rule"].strip('"')
        if rule == '':
            pass
        failed_rule_select = (
            f"""SELECT global_temp.rule_data.* , 'Bad' as Quality, """
            f"""'{record["rule_id"]}' as RuleID, """
            f"""'{record["failed_message"].strip('"')}' as FailReason """
            f"""FROM global_temp.rule_data WHERE ({rule})"""
        )
        if count == len(rows) - 1:
            failed_ruleset_select += failed_rule_select
        else:
            failed_ruleset_select += failed_rule_select + " \nUNION\n "

    return failed_ruleset_select


def _build_row_from_schema(schema, gap_time, msg_ruleset_std):
    """Dummy record for missing interval data, typed per the Kafka schema."""
    row = {}
    for field in schema.fields:
        col_name = field.name
        dtype = field.dataType
        if col_name == "meter":
            row[col_name] = msg_ruleset_std
        elif isinstance(dtype, TimestampType):
            row[col_name] = gap_time
        elif isinstance(dtype, DoubleType):
            row[col_name] = 0.0
        elif isinstance(dtype, IntegerType):
            row[col_name] = 0
        elif isinstance(dtype, StringType):
            row[col_name] = ""
        else:
            row[col_name] = None
    return row


def _gap_detection(rules_df, topicname):
    row = (
        rules_df
        .filter(regexp_replace(col("dataframe_name"), '"', '') == topicname)
        .select(regexp_replace(col("rule"), '"', ''))
        .first()
    )
    return row[0]


def run(spark, cfg):
    conf = cfg.conf
    interval_topic = cfgmod.require(cfg.input_topic, "input-topic")
    ruleset_id = cfgmod.require(cfg.ruleset_id, "ruleset-id")
    msg_ruleset_std = cfgmod.require(cfg.ruleset_standard, "ruleset-standard")
    checkpoint = cfgmod.require(cfg.checkpoint_location, "checkpoint-location")

    good_topic = cfg.topic("good_topic")
    bad_topic = cfg.topic("bad_topic")
    flag_topic = cfg.topic("flag_topic")

    print(f"[validation] ruleset_id={ruleset_id} interval_topic={interval_topic} "
          f"ruleset_std={msg_ruleset_std}")

    interval_topic_schema = _get_topic_conf(conf, interval_topic)
    timestamp_column = interval_topic_schema["timestamp_column"]

    schemas = cfgmod.build_rules_schemas(spark, conf, interval_topic_schema["schema"])
    kafka_schema = schemas["kafka"]

    df_rules_list, df_rules_set, df_rules = cfgmod.fetch_rules_from_s3(
        spark, conf, schemas["rules"], schemas["rulelist"], schemas["ruleset"]
    )
    rules_dict = cfgmod.build_rules_dict(df_rules_list, df_rules_set, df_rules)

    gap_check = _gap_detection(df_rules, interval_topic)
    combined_select = _createSqlByRuleset(rules_dict, ruleset_id)
    print("Rules Query:\n" + combined_select)
    bad_standard_select = _createSqlByRulesetWithFailReason(rules_dict, ruleset_id)
    print("Rules Query with Reason:\n" + bad_standard_select)

    def write_to_kafka(processed_batch, topic_name):
        processed_batch_updated = processed_batch.withColumn(
            "msg_received_timestamp",
            date_format(col("received_timestamp"), "yyyy-MM-dd HH:mm:ss"),
        ).drop(col("received_timestamp"))
        writer = (
            processed_batch_updated
            .selectExpr("CAST(meter AS STRING) AS key", "to_json(struct(*)) AS value")
            .write.format("kafka")
        )
        cfgmod.apply_kafka_options(writer, cfg).option("topic", topic_name).save()
        print('batch sent to topic: {}'.format(topic_name))

    def process_query(sparkdf, sql_query):
        print("Processing SQL Query")
        spark.catalog.dropGlobalTempView("rule_data")
        sparkdf.createOrReplaceGlobalTempView("rule_data")
        if sql_query != "":
            return spark.sql(sql_query)
        return sparkdf

    def missing_data_write(gap_time):
        flag_data = _build_row_from_schema(kafka_schema, gap_time, msg_ruleset_std)
        missing_df = spark.createDataFrame([flag_data], schema=kafka_schema)
        writer = (
            missing_df
            .selectExpr("CAST(meter AS STRING) AS key", "to_json(struct(*)) AS value")
            .write.format("kafka")
        )
        cfgmod.apply_kafka_options(writer, cfg).option("topic", flag_topic).save()
        print('batch sent to topic: {}'.format(flag_topic))

    def data_validation(batch):
        start_time = time.time()
        failed_ruleset = process_query(batch, combined_select)

        if failed_ruleset.rdd.isEmpty():
            print("Writing to good Kafka Topic")
            batch.show()
            write_to_kafka(batch, good_topic)
            print("--- %s seconds ---" % (time.time() - start_time))
        else:
            passed_ruleset = batch.exceptAll(failed_ruleset)
            print("Writing to good Kafka Topic")
            passed_ruleset.show()
            write_to_kafka(passed_ruleset, good_topic)
            print("--- %s seconds ---" % (time.time() - start_time))
            print("Writing to Bad Kafka Topic")
            failed_ruleset.show()
            failed_with_reason = process_query(failed_ruleset, bad_standard_select)
            write_to_kafka(failed_with_reason, bad_topic)

    def process_batch(df, epoch_id):
        if df.rdd.isEmpty():
            print("RDD is Empty - Return from Function process_batch")
            return

        df.createOrReplaceGlobalTempView("input")

        current_timestamp = datetime.now()
        current_hour = current_timestamp.hour
        gap_timestamp = current_timestamp - timedelta(minutes=10)

        gap_validation_query = (
            f"SELECT * FROM global_temp.input WHERE {gap_check} "
            f"AND HOUR({timestamp_column})== {str(current_hour)}"
        )
        print("Missing Data Validation Query: ")
        print(gap_validation_query)
        gap_validation_df = spark.sql(gap_validation_query)

        if gap_validation_df.rdd.isEmpty():
            missing_data_write(gap_timestamp)
        else:
            data_validation(gap_validation_df)

    reader = spark.readStream.format("kafka")
    kafka_df = (
        cfgmod.apply_kafka_options(reader, cfg)
        .option("subscribe", interval_topic)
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
