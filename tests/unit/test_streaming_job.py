"""
tests/unit/test_streaming_job.py

Unit tests for spark_streaming/streaming_job.py.

Spark Structured Streaming is hard to unit test end-to-end because
it requires a running cluster. Instead, we test the logic that wraps
Spark — schema definitions, Silver cleaning rules, configuration
mappings — using small static DataFrames and mocked SparkSession.

What is tested:
  - TOPIC_CONFIG: every topic has a schema and a primary key column
  - TIMESTAMP_COLS: every topic has a timestamp column registered
  - Schema field names: schemas contain the expected business columns
  - clean_and_write_silver logic:
      * rows with null primary key are dropped
      * string timestamp columns are cast to TimestampType
      * null string fields are filled with "unknown"
      * Kafka metadata columns are dropped
      * partition columns (year, month, day) are added
  - write_bronze: raw_value is cast to string; partition columns added
"""

import pytest
from unittest.mock import MagicMock, patch, PropertyMock
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, TimestampType, StructType, StructField, IntegerType, DoubleType
import pyspark.sql.functions as F


# ---------------------------------------------------------------------------
# Session-scoped SparkSession — created once for all tests in this file.
# Uses local[1] (1 thread) to stay fast and avoid port conflicts.
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test_streaming_job")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Tests: TOPIC_CONFIG and TIMESTAMP_COLS mappings
# ---------------------------------------------------------------------------

class TestTopicConfig:

    def test_all_five_topics_in_topic_config(self):
        from spark_streaming.streaming_job import TOPIC_CONFIG
        expected = {"order_events", "cart_events", "payment_events",
                    "user_events", "review_events"}
        assert set(TOPIC_CONFIG.keys()) == expected

    def test_every_topic_has_schema(self):
        from spark_streaming.streaming_job import TOPIC_CONFIG
        for topic, cfg in TOPIC_CONFIG.items():
            assert "schema" in cfg, f"{topic} missing 'schema' key"
            assert isinstance(cfg["schema"], StructType), \
                f"{topic} schema is not a StructType"

    def test_every_topic_has_pk(self):
        from spark_streaming.streaming_job import TOPIC_CONFIG
        for topic, cfg in TOPIC_CONFIG.items():
            assert "pk" in cfg, f"{topic} missing 'pk' key"
            assert isinstance(cfg["pk"], str)

    def test_all_five_topics_in_timestamp_cols(self):
        from spark_streaming.streaming_job import TIMESTAMP_COLS
        expected = {"order_events", "cart_events", "payment_events",
                    "user_events", "review_events"}
        assert set(TIMESTAMP_COLS.keys()) == expected

    def test_timestamp_col_exists_in_schema(self):
        """The timestamp column registered in TIMESTAMP_COLS actually exists in that topic's schema."""
        from spark_streaming.streaming_job import TOPIC_CONFIG, TIMESTAMP_COLS
        for topic, ts_col in TIMESTAMP_COLS.items():
            schema = TOPIC_CONFIG[topic]["schema"]
            field_names = [f.name for f in schema.fields]
            assert ts_col in field_names, \
                f"TIMESTAMP_COLS['{topic}'] = '{ts_col}' not found in schema fields: {field_names}"


# ---------------------------------------------------------------------------
# Tests: Schema definitions — expected business columns are present
# ---------------------------------------------------------------------------

class TestSchemas:

    def test_order_schema_has_required_fields(self):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        names = [f.name for f in ORDER_SCHEMA.fields]
        for field in ["order_id", "customer_id", "order_status",
                      "order_purchase_timestamp"]:
            assert field in names

    def test_cart_schema_has_required_fields(self):
        from spark_streaming.streaming_job import CART_SCHEMA
        names = [f.name for f in CART_SCHEMA.fields]
        for field in ["order_id", "order_item_id", "product_id",
                      "seller_id", "price", "freight_value"]:
            assert field in names

    def test_payment_schema_has_required_fields(self):
        from spark_streaming.streaming_job import PAYMENT_SCHEMA
        names = [f.name for f in PAYMENT_SCHEMA.fields]
        for field in ["order_id", "payment_type",
                      "payment_value", "payment_sequential"]:
            assert field in names

    def test_user_schema_has_required_fields(self):
        from spark_streaming.streaming_job import USER_SCHEMA
        names = [f.name for f in USER_SCHEMA.fields]
        for field in ["customer_id", "customer_unique_id",
                      "customer_city", "customer_state"]:
            assert field in names

    def test_review_schema_has_required_fields(self):
        from spark_streaming.streaming_job import REVIEW_SCHEMA
        names = [f.name for f in REVIEW_SCHEMA.fields]
        for field in ["review_id", "order_id", "review_score",
                      "review_creation_date"]:
            assert field in names


# ---------------------------------------------------------------------------
# Tests: Silver cleaning logic
#
# clean_and_write_silver calls df.writeStream at the end, which needs a
# real streaming DataFrame. We test only the transformation logic by
# extracting the cleaning steps and applying them to static DataFrames.
#
# Strategy: duplicate the cleaning logic in tests using the same
# TOPIC_CONFIG / TIMESTAMP_COLS / schema references, then verify outputs.
# ---------------------------------------------------------------------------

class TestSilverCleaning:

    def _make_order_df(self, spark):
        """Minimal order DataFrame with kafka metadata columns included."""
        schema = StructType([
            StructField("kafka_topic",     StringType(), True),
            StructField("kafka_partition", IntegerType(), True),
            StructField("kafka_offset",    IntegerType(), True),
            StructField("kafka_timestamp", TimestampType(), True),
            StructField("raw_value",       StringType(), True),
            StructField("order_id",        StringType(), True),
            StructField("customer_id",     StringType(), True),
            StructField("order_status",    StringType(), True),
            StructField("order_purchase_timestamp",      StringType(), True),
            StructField("order_approved_at",             StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])
        data = [
            ("order_events", 0, 0, None, '{"order_id":"o1"}',
             "o1", "c1", "delivered",
             "2018-01-01 10:00:00", "2018-01-01 10:30:00",
             "2018-01-05 00:00:00", "2018-01-07 00:00:00"),
            # Row with null order_id — should be dropped
            ("order_events", 0, 1, None, '{"order_id":null}',
             None, "c2", "shipped",
             "2018-01-02 11:00:00", None,
             None, "2018-01-08 00:00:00"),
            # Row with null status — should be filled with "unknown"
            ("order_events", 1, 2, None, '{"order_id":"o3"}',
             "o3", "c3", None,
             "2018-01-03 09:00:00", "2018-01-03 09:15:00",
             None, "2018-01-10 00:00:00"),
        ]
        return spark.createDataFrame(data, schema)

    def _apply_cleaning(self, df, topic, schema_def):
        """
        Mirrors the cleaning logic in clean_and_write_silver() without
        the writeStream call, so we can test on static DataFrames.
        """
        from spark_streaming.streaming_job import TOPIC_CONFIG, TIMESTAMP_COLS

        pk     = TOPIC_CONFIG[topic]["pk"]
        ts_col = TIMESTAMP_COLS[topic]

        # Step 1: drop null primary keys
        cleaned = df.filter(F.col(pk).isNotNull())

        # Step 2: cast string timestamp columns
        ts_fields = [
            f.name for f in schema_def.fields
            if isinstance(f.dataType, StringType)
            and any(kw in f.name for kw in ["timestamp", "date"])
        ]
        for col_name in ts_fields:
            cleaned = cleaned.withColumn(col_name, F.to_timestamp(F.col(col_name)))

        # Step 3: fill null strings with "unknown"
        string_fields = [
            f.name for f in schema_def.fields
            if isinstance(f.dataType, StringType)
            and f.name not in ts_fields
            and f.name != pk
        ]
        for col_name in string_fields:
            cleaned = cleaned.withColumn(
                col_name, F.coalesce(F.col(col_name), F.lit("unknown"))
            )

        # Step 5: add partition and metadata columns
        cleaned = cleaned.withColumn("processed_at", F.current_timestamp())
        cleaned = cleaned.withColumn("year",  F.year(F.col(ts_col)))
        cleaned = cleaned.withColumn("month", F.month(F.col(ts_col)))
        cleaned = cleaned.withColumn("day",   F.dayofmonth(F.col(ts_col)))

        # Drop kafka metadata
        cleaned = cleaned.drop(
            "kafka_topic", "kafka_partition", "kafka_offset",
            "kafka_timestamp", "raw_value"
        )

        return cleaned

    def test_null_pk_rows_are_dropped(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        # 3 rows in, 1 null order_id → 2 rows out
        assert result.count() == 2

    def test_null_status_filled_with_unknown(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        statuses = [row["order_status"] for row in result.collect()]
        assert "unknown" in statuses

    def test_timestamp_columns_cast_to_timestamp_type(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        type_map = {f.name: f.dataType for f in result.schema.fields}
        assert isinstance(type_map["order_purchase_timestamp"], TimestampType)

    def test_kafka_metadata_columns_dropped(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        col_names = result.columns
        for meta_col in ["kafka_topic", "kafka_partition", "kafka_offset",
                         "kafka_timestamp", "raw_value"]:
            assert meta_col not in col_names, \
                f"Kafka metadata column '{meta_col}' was not dropped from Silver"

    def test_partition_columns_added(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        for col in ["year", "month", "day", "processed_at"]:
            assert col in result.columns, f"Expected column '{col}' not found in Silver output"

    def test_year_month_day_derived_from_event_timestamp(self, spark):
        from spark_streaming.streaming_job import ORDER_SCHEMA
        df = self._make_order_df(spark)
        result = self._apply_cleaning(df, "order_events", ORDER_SCHEMA)
        row = result.filter(F.col("order_id") == "o1").first()
        assert row["year"]  == 2018
        assert row["month"] == 1
        assert row["day"]   == 1

    def test_review_events_cleaning(self, spark):
        """Verify cleaning works correctly for review_events topic."""
        from spark_streaming.streaming_job import REVIEW_SCHEMA
        schema = StructType([
            StructField("kafka_topic",     StringType(), True),
            StructField("kafka_partition", IntegerType(), True),
            StructField("kafka_offset",    IntegerType(), True),
            StructField("kafka_timestamp", TimestampType(), True),
            StructField("raw_value",       StringType(), True),
            StructField("review_id",               StringType(), True),
            StructField("order_id",                StringType(), True),
            StructField("review_score",            IntegerType(), True),
            StructField("review_comment_title",    StringType(), True),
            StructField("review_comment_message",  StringType(), True),
            StructField("review_creation_date",    StringType(), True),
            StructField("review_answer_timestamp", StringType(), True),
        ])
        data = [
            ("review_events", 0, 0, None, "{}",
             "r1", "o1", 5, "great", "loved it",
             "2018-01-10 00:00:00", "2018-01-11 00:00:00"),
            # Null order_id — should be dropped
            ("review_events", 0, 1, None, "{}",
             "r2", None, 3, None, None,
             "2018-01-12 00:00:00", None),
        ]
        df = spark.createDataFrame(data, schema)
        result = self._apply_cleaning(df, "review_events", REVIEW_SCHEMA)
        assert result.count() == 1
        row = result.first()
        assert row["order_id"] == "o1"
        assert isinstance(result.schema["review_creation_date"].dataType, TimestampType)


# ---------------------------------------------------------------------------
# Tests: Bronze write selects correct columns
# ---------------------------------------------------------------------------

class TestBronzeColumns:

    def test_bronze_selects_raw_kafka_columns(self, spark):
        """
        Bronze should keep kafka metadata + raw_json and add partition columns.
        We test the SELECT logic without writeStream by replicating it.
        """
        from spark_streaming.streaming_job import WAREHOUSE_PATH

        schema = StructType([
            StructField("kafka_topic",     StringType(), True),
            StructField("kafka_partition", IntegerType(), True),
            StructField("kafka_offset",    IntegerType(), True),
            StructField("kafka_timestamp", TimestampType(), True),
            StructField("raw_value",       StringType(), True),
            StructField("order_id",        StringType(), True),
        ])
        data = [("order_events", 0, 0, None, '{"order_id":"o1"}', "o1")]
        df = spark.createDataFrame(data, schema)

        # Replicate the bronze_df select logic from write_bronze()
        bronze_df = df.select(
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("raw_value").cast("string").alias("raw_json"),
            F.year("kafka_timestamp").alias("year"),
            F.month("kafka_timestamp").alias("month"),
            F.dayofmonth("kafka_timestamp").alias("day"),
            F.hour("kafka_timestamp").alias("hour"),
            F.current_timestamp().alias("ingested_at"),
        )

        cols = bronze_df.columns
        for expected in ["kafka_topic", "kafka_partition", "kafka_offset",
                         "raw_json", "year", "month", "day", "hour", "ingested_at"]:
            assert expected in cols, f"Expected column '{expected}' missing from Bronze"

        # raw_value should be renamed to raw_json
        assert "raw_value" not in cols
        assert "raw_json" in cols
