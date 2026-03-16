"""
spark_streaming/streaming_job.py

Core processing engine of the pipeline. Runs continuously as a
Spark Structured Streaming application.

Reads from all 5 Kafka topics in micro-batches and writes to two
layers simultaneously for each topic:

  Bronze → raw JSON exactly as received from Kafka (immutable audit log)
  Silver → cleaned, typed, structured Parquet (source for Gold batch job)

Why Parquet for Silver (not Avro):
  Avro requires extra JARs and a schema registry to read back reliably.
  PySpark supports Parquet natively with zero extra config. Schema
  enforcement is handled by our explicit StructType definitions, giving
  us the same safety guarantee without the operational overhead.

Run inside the Spark container via spark-submit:
  spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
    /opt/spark_streaming/streaming_job.py

Dependencies:
  - Kafka running on kafka:29092 (internal Docker network)
  - Producer publishing events to all 5 topics
  - warehouse/ directory mounted at /opt/warehouse
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType
)

from config.settings import (
    KAFKA_BROKER_INTERNAL as KAFKA_BROKER,
    WAREHOUSE_PATH,
    CHECKPOINT_BASE,
    TOPICS as TOPICS_CONFIG,
    WATERMARK_DURATION,
    MAX_OFFSETS_PER_TRIGGER,
    TRIGGER_INTERVAL,
)

# ─────────────────────────────────────────────────────────────
# SECTION 1: TOPIC LIST
# Derived from settings — keys only, no partition/key metadata needed here.
# ─────────────────────────────────────────────────────────────

TOPICS = list(TOPICS_CONFIG.keys())


# ─────────────────────────────────────────────────────────────
# SECTION 2: SCHEMA DEFINITIONS
#
# Kafka delivers every message as raw bytes. Spark cannot infer
# types from bytes — we must declare the expected structure.
#
# These schemas mirror exactly what event_generator.py publishes.
# If the producer adds a new field, add it here too.
#
# All timestamp fields are StringType at parse time because JSON
# timestamps arrive as strings. We cast them to TimestampType
# during Silver cleaning.
# ─────────────────────────────────────────────────────────────

ORDER_SCHEMA = StructType([
    StructField("order_id",                      StringType(),  True),
    StructField("customer_id",                   StringType(),  True),
    StructField("order_status",                  StringType(),  True),
    StructField("order_purchase_timestamp",      StringType(),  True),
    StructField("order_approved_at",             StringType(),  True),
    StructField("order_delivered_customer_date", StringType(),  True),
    StructField("order_estimated_delivery_date", StringType(),  True),
])

CART_SCHEMA = StructType([
    StructField("order_id",                 StringType(),  True),
    StructField("order_item_id",            IntegerType(), True),
    StructField("product_id",               StringType(),  True),
    StructField("seller_id",                StringType(),  True),
    StructField("price",                    DoubleType(),  True),
    StructField("freight_value",            DoubleType(),  True),
    StructField("customer_id",              StringType(),  True),
    StructField("event_type",               StringType(),  True),
    StructField("order_purchase_timestamp", StringType(),  True),
])

PAYMENT_SCHEMA = StructType([
    StructField("order_id",                 StringType(),  True),
    StructField("payment_sequential",       IntegerType(), True),
    StructField("payment_type",             StringType(),  True),
    StructField("payment_installments",     IntegerType(), True),
    StructField("payment_value",            DoubleType(),  True),
    StructField("order_purchase_timestamp", StringType(),  True),
])

USER_SCHEMA = StructType([
    StructField("customer_id",              StringType(),  True),
    StructField("customer_unique_id",       StringType(),  True),
    StructField("customer_city",            StringType(),  True),
    StructField("customer_state",           StringType(),  True),
    StructField("customer_zip_code_prefix", StringType(),  True),
    StructField("first_order_timestamp",    StringType(),  True),
])

REVIEW_SCHEMA = StructType([
    StructField("review_id",               StringType(),  True),
    StructField("order_id",                StringType(),  True),
    StructField("review_score",            IntegerType(), True),
    StructField("review_comment_title",    StringType(),  True),
    StructField("review_comment_message",  StringType(),  True),
    StructField("review_creation_date",    StringType(),  True),
    StructField("review_answer_timestamp", StringType(),  True),
])

# Map each topic to its schema and primary key column
TOPIC_CONFIG = {
    "order_events":   {"schema": ORDER_SCHEMA,   "pk": "order_id"},
    "cart_events":    {"schema": CART_SCHEMA,    "pk": "order_id"},
    "payment_events": {"schema": PAYMENT_SCHEMA, "pk": "order_id"},
    "user_events":    {"schema": USER_SCHEMA,    "pk": "customer_id"},
    "review_events":  {"schema": REVIEW_SCHEMA,  "pk": "order_id"},
}

# Which column carries the event timestamp for each topic
# Used for watermarking (late data handling)
TIMESTAMP_COLS = {
    "order_events":   "order_purchase_timestamp",
    "cart_events":    "order_purchase_timestamp",
    "payment_events": "order_purchase_timestamp",
    "user_events":    "first_order_timestamp",
    "review_events":  "review_creation_date",
}


# ─────────────────────────────────────────────────────────────
# SECTION 3: SPARK SESSION
#
# Created once and reused across all streaming queries.
# spark-sql-kafka package is provided via spark-submit --packages.
# ─────────────────────────────────────────────────────────────

def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommercePipelineStreaming")
        # Reduce default shuffle partitions from 200 to 10.
        # 200 is designed for large clusters. On our 2-core local
        # worker it creates 200 tiny tasks — wasteful and slow.
        .config("spark.sql.shuffle.partitions", "10")
        # How often Spark polls Kafka for new messages (ms)
        .config("spark.streaming.kafka.consumer.poll.ms", "1000")
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────
# SECTION 4: KAFKA READER
#
# Reads from one Kafka topic and returns a DataFrame with:
#   - All Kafka metadata columns (topic, partition, offset, timestamp)
#   - Parsed business fields extracted from the JSON value
#
# startingOffsets="latest" means: when this job first starts,
# only read new messages arriving from now on. Use "earliest"
# if you want to replay all historical messages already in Kafka.
# ─────────────────────────────────────────────────────────────

def read_kafka_topic(spark, topic, schema):
    # Read raw Kafka stream — value column is binary (bytes)
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        # Maximum messages per partition per micro-batch.
        # Prevents one busy partition from overwhelming memory.
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
    )

    # Parse the binary value column as JSON using our schema.
    # from_json returns a struct column; .* expands it into individual columns.
    parsed = raw.select(
        # Kafka metadata — preserved for Bronze layer
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        # Raw value bytes — preserved for Bronze layer
        F.col("value").alias("raw_value"),
        # Parsed business fields
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    ).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_value",
        "data.*"   # expand all parsed fields as top-level columns
    )

    return parsed


# ─────────────────────────────────────────────────────────────
# SECTION 5: BRONZE WRITER
#
# Writes raw JSON to the Bronze layer — exactly what came off
# Kafka, byte for byte. Nothing is cleaned or modified.
#
# Bronze is the immutable audit log. If Silver or Gold has a bug,
# you reprocess from Bronze. It answers: "What did we receive?"
#
# Partitioned by ingestion date (year/month/day/hour) so you can
# quickly locate all data received in a given hour for debugging.
#
# Uses "append" mode — Bronze data is never overwritten or deleted.
# ─────────────────────────────────────────────────────────────

def write_bronze(df, topic):
    bronze_df = df.select(
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        # Store the raw JSON string (not bytes) for human readability
        F.col("raw_value").cast("string").alias("raw_json"),
        # Partition columns — derived from Kafka ingestion timestamp
        F.year("kafka_timestamp").alias("year"),
        F.month("kafka_timestamp").alias("month"),
        F.dayofmonth("kafka_timestamp").alias("day"),
        F.hour("kafka_timestamp").alias("hour"),
        # When this row was written to Bronze
        F.current_timestamp().alias("ingested_at"),
    )

    return (
        bronze_df.writeStream
        .format("json")
        .outputMode("append")
        .option("path", f"{WAREHOUSE_PATH}/bronze/{topic}")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze/{topic}")
        .partitionBy("year", "month", "day", "hour")
        # Trigger: process available data every 30 seconds.
        # Balances latency vs file count (more frequent = more small files).
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


# ─────────────────────────────────────────────────────────────
# SECTION 6: SILVER CLEANING + WRITER
#
# Cleans the parsed DataFrame and writes to Silver as Parquet.
#
# Cleaning steps applied to ALL topics:
#   1. Drop rows where primary key is null (unusable rows)
#   2. Cast string timestamp columns to proper TimestampType
#   3. Fill null string fields with "unknown" (prevents downstream nulls)
#   4. Apply watermark on event timestamp for late data handling
#   5. Add processing metadata column (processed_at)
#
# Partitioned by event date (year/month/day) — coarser than Bronze
# because Silver is queried by day, not by hour.
#
# Uses "append" mode — the batch job later reads Silver to build Gold.
# ─────────────────────────────────────────────────────────────

def clean_and_write_silver(df, topic, schema):
    pk          = TOPIC_CONFIG[topic]["pk"]
    ts_col      = TIMESTAMP_COLS[topic]

    # Step 1: Drop rows with null primary key
    # A row with no order_id or customer_id cannot be joined to anything
    cleaned = df.filter(F.col(pk).isNotNull())

    # Step 2: Cast timestamp string columns to proper TimestampType
    # Identify timestamp-like string columns from the schema
    ts_fields = [
        f.name for f in schema.fields
        if isinstance(f.dataType, StringType)
        and any(kw in f.name for kw in ["timestamp", "date"])
    ]
    for col_name in ts_fields:
        cleaned = cleaned.withColumn(
            col_name,
            F.to_timestamp(F.col(col_name))
        )

    # Step 3: Fill null string fields with "unknown"
    string_fields = [
        f.name for f in schema.fields
        if isinstance(f.dataType, StringType)
        and f.name not in ts_fields
        and f.name != pk
    ]
    for col_name in string_fields:
        cleaned = cleaned.withColumn(
            col_name,
            F.coalesce(F.col(col_name), F.lit("unknown"))
        )

    # Step 4: Apply watermark on the event timestamp column.
    # Watermarking tells Spark: "I'll accept data up to WATERMARK_DURATION
    # late. After that, close the window and stop waiting."
    # Without this, Spark must hold state forever for streaming aggregations.
    cleaned = cleaned.withWatermark(ts_col, WATERMARK_DURATION)

    # Step 5: Add partition columns and processing metadata
    silver_df = cleaned.withColumn(
        "processed_at", F.current_timestamp()
    ).withColumn(
        "year",  F.year(F.col(ts_col))
    ).withColumn(
        "month", F.month(F.col(ts_col))
    ).withColumn(
        "day",   F.dayofmonth(F.col(ts_col))
    )

    # Drop the raw Kafka metadata columns — not needed in Silver
    silver_df = silver_df.drop(
        "kafka_topic", "kafka_partition", "kafka_offset",
        "kafka_timestamp", "raw_value"
    )

    return (
        silver_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", f"{WAREHOUSE_PATH}/silver/{topic}")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver/{topic}")
        .partitionBy("year", "month", "day")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


# ─────────────────────────────────────────────────────────────
# SECTION 7: MAIN — START ALL STREAMING QUERIES
#
# For each of the 5 topics, we start 2 streaming queries:
#   Query A: Bronze writer (raw JSON)
#   Query B: Silver writer (cleaned Parquet)
#
# That's 10 concurrent streaming queries total. Each has its own
# independent checkpoint so failures are isolated — if the Silver
# writer for cart_events fails, the other 9 queries keep running.
#
# awaitAnyTermination() blocks the driver process and keeps all
# queries alive. The job runs until you kill it manually or one
# query terminates with an error.
# ─────────────────────────────────────────────────────────────

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")  # suppress INFO noise

    queries = []

    for topic in TOPICS:
        schema = TOPIC_CONFIG[topic]["schema"]

        print(f"[INFO] Starting streaming queries for topic: {topic}")

        # Read from Kafka (one shared read, two writes)
        parsed_df = read_kafka_topic(spark, topic, schema)

        # Bronze — raw, immutable
        q_bronze = write_bronze(parsed_df, topic)
        queries.append(q_bronze)

        # Silver — cleaned, typed Parquet
        q_silver = clean_and_write_silver(parsed_df, topic, schema)
        queries.append(q_silver)

    print(f"[INFO] All {len(queries)} streaming queries started.")
    print(f"[INFO] Bronze path : {WAREHOUSE_PATH}/bronze/")
    print(f"[INFO] Silver path : {WAREHOUSE_PATH}/silver/")
    print(f"[INFO] Waiting for data... (Ctrl+C to stop)")

    # Block until any query terminates (error or manual stop)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
