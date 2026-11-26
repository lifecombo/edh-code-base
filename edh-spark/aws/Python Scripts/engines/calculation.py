'''
IBM Confidential
694907E
©Copyright IBM Corp. 2025
'''

'''
Calculation engine (refactored from calculationEngine.py).

Joins the missing/flag stream against LOAD_PROFILE / meter / USER_CONFIG_PARAMETERS
lookup tables, estimates t_kWh, and writes to the estimation topic.

Config (secret name, region, driver, topics, checkpoint) is now parameter-driven
instead of read from a hardcoded S3 conf path.
'''

from pyspark.sql.functions import col, from_json, date_format
from pyspark.sql.types import StructType, StructField, StringType
import pyspark.sql.functions as F

from . import config as cfgmod


# Kafka input schema for the flag/missing topic (unchanged from the original engine).
KAFKA_INPUT_SCHEMA = StructType([
    StructField('x_Timestamp', StringType(), True),
    StructField('t_kWh', StringType(), True),
    StructField('z_Avg_Voltage', StringType(), True),
    StructField('z_Avg_Current', StringType(), True),
    StructField('y_Freq', StringType(), True),
    StructField('meter', StringType(), True),
    StructField('validation_flag', StringType(), True),
])


def _read_table(spark, table_name, connection_properties, jdbc_url):
    return spark.read.jdbc(url=jdbc_url, table=table_name, properties=connection_properties)


def _jdbc_conn(creds, driver):
    """Support both secret shapes: {jdbc_url, db_user, db_pwd} or {DBHOST, DBPORT, ...}."""
    if creds.get("jdbc_url"):
        jdbc_url = creds["jdbc_url"]
        user = creds.get("db_user") or creds.get("DBUSER")
        password = creds.get("db_pwd") or creds.get("DBPWD")
    else:
        jdbc_url = f"jdbc:postgresql://{creds['DBHOST']}:{creds['DBPORT']}/{creds['DBNAME']}"
        user = creds["DBUSER"]
        password = creds["DBPWD"]
    return jdbc_url, {"user": user, "password": password, "driver": driver}


def run(spark, cfg):
    secret_name = cfgmod.require(cfg.secret_name, "secret-name")
    region = cfgmod.require(cfg.region, "region")
    checkpoint = cfgmod.require(cfg.checkpoint_location, "checkpoint-location")

    input_topic = cfg.topic("flag_topic")
    output_topic = cfg.topic("estimation_topic")

    print(f"[calculation] input_topic={input_topic} output_topic={output_topic}")

    creds = cfgmod.get_secrets(secret_name, region)
    jdbc_url, connection_properties = _jdbc_conn(creds, cfg.driver)

    # Read + join lookup tables.
    profile_df = _read_table(spark, "LOAD_PROFILE", connection_properties, jdbc_url)
    meter_df = _read_table(spark, "meter", connection_properties, jdbc_url)
    user_df = _read_table(spark, "USER_CONFIG_PARAMETERS", connection_properties, jdbc_url)

    result_df = meter_df.join(
        profile_df,
        (meter_df['GROUP_ID'] == profile_df['GROUP_ID']) &
        (meter_df['GROUP_VERSION'] == profile_df['GROUP_VERSION']),
        'inner',
    )

    result_df = result_df.withColumn(
        "PROFILE_MONTH",
        F.expr(
            "CASE WHEN PROFILE_MONTH='JAN' THEN '1' WHEN PROFILE_MONTH='FEB' THEN '2' "
            "WHEN PROFILE_MONTH='MAR' THEN '3' WHEN PROFILE_MONTH='APR' THEN '4' "
            "WHEN PROFILE_MONTH='MAY' THEN '5' WHEN PROFILE_MONTH='JUN' THEN '6' "
            "WHEN PROFILE_MONTH='JUL' THEN '7' WHEN PROFILE_MONTH='AUG' THEN '8' "
            "WHEN PROFILE_MONTH='SEP' THEN '9' WHEN PROFILE_MONTH='OCT' THEN '10' "
            "WHEN PROFILE_MONTH='NOV' THEN '11' WHEN PROFILE_MONTH='DEC' THEN '12' ELSE '' END"
        ),
    )

    user_df = user_df.withColumnRenamed('METER_ID', 'USER_METER_ID')
    result_df = result_df.join(
        user_df,
        (result_df['PROFILE_DESCRIPTION'] == user_df['PARAMETER_NAME']) &
        (result_df['PROFILE_MONTH'] == user_df['LIMIT_WINDOW']) &
        (result_df['METER_ID'] == user_df['USER_METER_ID']),
        'inner',
    )

    result_df = result_df.select(
        "meter_id", "INTERVAL_START", "INTERVAL_END", "ACTIVE_POWER", "REACTIVE_POWER",
        "PROFILE_DESCRIPTION", "PROFILE_MONTH", "HIGH_LIMITING_VALUE",
    )

    user_df = user_df.select("PARAMETER_NAME", "USER_METER_ID", "HIGH_LIMITING_VALUE")
    user_df = user_df.filter(
        (col("PARAMETER_NAME") == "z_Avg_Voltage") |
        (col("PARAMETER_NAME") == "z_Avg_Current") |
        (col("PARAMETER_NAME") == "y_Freq")
    )
    user_df = user_df.groupBy("USER_METER_ID").pivot("PARAMETER_NAME").agg(
        {"HIGH_LIMITING_VALUE": "first"}
    )

    result_df = result_df.join(
        user_df,
        (result_df['METER_ID'] == user_df['USER_METER_ID']),
        'inner',
    )

    def write_to_kafka(processed_batch, topic):
        processed_batch_updated = processed_batch.withColumn(
            "msg_received_timestamp",
            date_format(col("received_timestamp"), "yyyy-MM-dd HH:mm:ss"),
        ).drop(col("received_timestamp"))
        writer = (
            processed_batch_updated
            .selectExpr("CAST(meter AS STRING) AS key", "to_json(struct(*)) AS value")
            .write.format("kafka")
        )
        cfgmod.apply_kafka_options(writer, cfg).option("topic", topic).save()
        print('batch sent to topic: {}'.format(topic))

    def process_batch(df, epoch_id):
        if df.rdd.isEmpty():
            print("RDD is Empty - Return from Function process_batch")
            pass

        print("Meter_Reading")
        df.show()

        df = df.withColumnRenamed("z_Avg_Voltage", "z_Avg_Voltage1")
        df = df.withColumnRenamed("z_Avg_Current", "z_Avg_Current1")
        df = df.withColumnRenamed("y_Freq", "y_Freq1")

        joined_df = result_df.join(
            df,
            (result_df['METER_ID'] == df['meter']) &
            (df['x_Timestamp'] >= result_df['INTERVAL_START']) &
            (df['x_Timestamp'] <= result_df['INTERVAL_END']),
            'inner',
        )

        joined_df = joined_df.withColumn("t_kWh", F.expr("HIGH_LIMITING_VALUE * ACTIVE_POWER"))
        joined_df = joined_df.select(
            "x_Timestamp", "t_kWh", "z_Avg_Voltage", "z_Avg_Current", "y_Freq",
            "meter", "validation_flag", "received_timestamp",
        )
        joined_df.show()

        print("Writing to estimatedDeviceMeterData Kafka Topic")
        write_to_kafka(joined_df, output_topic)

    reader = spark.readStream.format("kafka")
    df = (
        cfgmod.apply_kafka_options(reader, cfg)
        .option("subscribe", input_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            from_json(col("value").cast("string"), KAFKA_INPUT_SCHEMA).alias("parsed_value"),
            col("timestamp").cast("timestamp").alias("received_timestamp"),
        )
        .select("parsed_value.*", "received_timestamp")
    )

    (
        df.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .start()
        .awaitTermination()
    )
