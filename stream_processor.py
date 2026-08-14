from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, count
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType
from google.cloud import bigquery

spark = SparkSession.builder.appName("HSLStreamProcessor").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
bq_client = bigquery.Client.from_service_account_json("/workspace/gcp-credentials.json")
BQ_PROJECT = "hsl-transit-505305"   # replace with your actual project ID
BQ_DATASET = "hsl_transit"

ALERTS_SCHEMA = [
    bigquery.SchemaField("window_start", "TIMESTAMP"),
    bigquery.SchemaField("window_end", "TIMESTAMP"),
    bigquery.SchemaField("route", "STRING"),
    bigquery.SchemaField("transport_mode", "STRING"),
    bigquery.SchemaField("update_count", "INTEGER"),
    bigquery.SchemaField("avg_speed", "FLOAT"),
    bigquery.SchemaField("avg_delay", "FLOAT"),
]

def push_to_bigquery(rows, table_name, schema=None):
    if not rows:
        return
    table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{table_name}"
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    if schema:
        job_config.schema = schema
    else:
        job_config.autodetect = True
    bq_client.load_table_from_json(rows, table_id, job_config=job_config).result()

def rows_for_bigquery(df):
    rows = [row.asDict() for row in df.collect()]
    for r in rows:
        for k, v in r.items():
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()
    return rows

schema = StructType() \
    .add("desi", StringType()) \
    .add("dir", StringType()) \
    .add("oper", IntegerType()) \
    .add("veh", IntegerType()) \
    .add("tst", StringType()) \
    .add("spd", DoubleType()) \
    .add("lat", DoubleType()) \
    .add("long", DoubleType()) \
    .add("dl", IntegerType()) \
    .add("route", StringType()) \
    .add("transport_mode", StringType())

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "hsl-vehicle-positions") \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*") \
    .withColumn("event_time", col("tst").cast("timestamp")) \
    .withWatermark("event_time", "2 minutes")

cleaned = parsed.filter(col("dl").isNull() | ((col("dl") > -7200) & (col("dl") < 7200)))

agg = cleaned.groupBy(
    window(col("event_time"), "1 minute"),
    col("route"),
    col("transport_mode")
).agg(
    count("*").alias("update_count"),
    avg("spd").alias("avg_speed"),
    avg("dl").alias("avg_delay")
)

alerts = agg.filter(col("avg_delay") < -180)  # more than 3 min behind schedule on average

def write_bronze(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/hsl_transit") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "raw_vehicle_pings") \
        .option("user", "hsl") \
        .option("password", "hsl_password") \
        .mode("append") \
        .save()
    push_to_bigquery(rows_for_bigquery(batch_df), "raw_vehicle_pings")

def write_to_postgres(batch_df, batch_id):
    flattened = batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("route"),
        col("transport_mode"),
        col("update_count"),
        col("avg_speed"),
        col("avg_delay")
    )
    flattened.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/hsl_transit") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "route_window_stats") \
        .option("user", "hsl") \
        .option("password", "hsl_password") \
        .mode("append") \
        .save()
    push_to_bigquery(rows_for_bigquery(flattened), "route_window_stats")

def write_alerts(batch_df, batch_id):
    flattened = batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("route"),
        col("transport_mode"),
        col("update_count"),
        col("avg_speed"),
        col("avg_delay")
    )
    flattened.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/hsl_transit") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "route_alerts") \
        .option("user", "hsl") \
        .option("password", "hsl_password") \
        .mode("append") \
        .save()
    push_to_bigquery(rows_for_bigquery(flattened), "route_alerts", schema=ALERTS_SCHEMA)

bronze_query = parsed.writeStream \
    .outputMode("append") \
    .foreachBatch(write_bronze) \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/workspace/checkpoints/bronze") \
    .start()

alerts_query = alerts.writeStream \
    .outputMode("update") \
    .foreachBatch(write_alerts) \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/workspace/checkpoints/alerts") \
    .start()

gold_query = agg.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/workspace/checkpoints/postgres") \
    .start()

spark.streams.awaitAnyTermination()