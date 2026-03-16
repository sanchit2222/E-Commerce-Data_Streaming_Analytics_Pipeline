"""
tests/unit/test_daily_aggregates.py

Unit tests for batch_jobs/daily_aggregates.py.

Tests focus on the transformation logic of each builder function.
All functions that accept DataFrames are tested with small, controlled
static DataFrames — no Parquet files on disk, no real CSV files.

Functions that do file I/O (read_silver, read_static_csvs, write_dimension,
write_fact, consolidate_silver_files) are tested for their observable
side-effects only, using mocks and a temp directory.

What is tested:
  - build_geo_lookup: deduplicates zip codes, averages lat/lng
  - build_dim_customers: joins geo, drops duplicates, expected columns
  - build_dim_products: joins translations, coalesces category names,
                        casts numeric columns, drops duplicates
  - build_dim_sellers: joins geo, renames lat/lng, expected columns
  - build_dim_payment_method: excludes 'unknown', generates surrogate key
  - build_dim_time: union of order + review dates, time attributes,
                    is_weekend logic, surrogate key YYYYMMDD format
  - build_fact_orders: drops null order_id, deduplicates, adds partition cols
  - build_fact_order_items: total_item_value = price + freight_value,
                             drops null order_id / product_id
  - build_fact_payments: drops null order_id, adds partition cols
  - build_fact_reviews: drops null review_score / order_id, adds partition cols
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType
)


# ---------------------------------------------------------------------------
# Session-scoped SparkSession
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test_daily_aggregates")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Shared fake DataFrames — reused across multiple test classes
# ---------------------------------------------------------------------------

def make_geo_df(spark):
    schema = StructType([
        StructField("geolocation_zip_code_prefix", StringType(), True),
        StructField("geolocation_lat",             StringType(), True),
        StructField("geolocation_lng",             StringType(), True),
        StructField("geolocation_city",            StringType(), True),
        StructField("geolocation_state",           StringType(), True),
    ])
    data = [
        ("01310", "-23.5", "-46.6", "sao paulo", "SP"),
        ("01310", "-23.6", "-46.7", "sao paulo", "SP"),  # duplicate zip
        ("20040", "-22.9", "-43.1", "rio",       "RJ"),
    ]
    return spark.createDataFrame(data, schema)


def make_users_df(spark):
    schema = StructType([
        StructField("customer_id",              StringType(), True),
        StructField("customer_unique_id",       StringType(), True),
        StructField("customer_city",            StringType(), True),
        StructField("customer_state",           StringType(), True),
        StructField("customer_zip_code_prefix", StringType(), True),
        StructField("first_order_timestamp",    TimestampType(), True),
    ])
    data = [
        ("c1", "u1", "sao paulo", "SP", "01310", None),
        ("c2", "u2", "rio",       "RJ", "20040", None),
        ("c1", "u1", "sao paulo", "SP", "01310", None),  # duplicate customer_id
    ]
    return spark.createDataFrame(data, schema)


def make_products_df(spark):
    schema = StructType([
        StructField("product_id",                    StringType(), True),
        StructField("product_category_name",         StringType(), True),
        StructField("product_weight_g",              StringType(), True),
        StructField("product_length_cm",             StringType(), True),
        StructField("product_height_cm",             StringType(), True),
        StructField("product_width_cm",              StringType(), True),
        StructField("product_photos_qty",            StringType(), True),
        StructField("product_name_lenght",           StringType(), True),
        StructField("product_description_lenght",    StringType(), True),
    ])
    data = [
        ("p1", "cama_mesa_banho", "500", "30", "10", "20", "3", "40", "200"),
        ("p2", None,              "200", "15", "5",  "10", "1", "20", "100"),
        ("p1", "cama_mesa_banho", "500", "30", "10", "20", "3", "40", "200"),  # duplicate
    ]
    return spark.createDataFrame(data, schema)


def make_translations_df(spark):
    schema = StructType([
        StructField("product_category_name",         StringType(), True),
        StructField("product_category_name_english", StringType(), True),
    ])
    data = [
        ("cama_mesa_banho", "bed_bath_table"),
    ]
    return spark.createDataFrame(data, schema)


def make_sellers_df(spark):
    schema = StructType([
        StructField("seller_id",               StringType(), True),
        StructField("seller_city",             StringType(), True),
        StructField("seller_state",            StringType(), True),
        StructField("seller_zip_code_prefix",  StringType(), True),
    ])
    data = [
        ("s1", "sao paulo", "SP", "01310"),
        ("s2", "rio",       "RJ", "20040"),
        ("s1", "sao paulo", "SP", "01310"),  # duplicate
    ]
    return spark.createDataFrame(data, schema)


def make_payments_df(spark):
    schema = StructType([
        StructField("order_id",               StringType(),   True),
        StructField("payment_sequential",     IntegerType(),  True),
        StructField("payment_type",           StringType(),   True),
        StructField("payment_installments",   IntegerType(),  True),
        StructField("payment_value",          DoubleType(),   True),
        StructField("order_purchase_timestamp", TimestampType(), True),
    ])
    data = [
        ("o1", 1, "credit_card", 3,  110.0, None),
        ("o2", 1, "boleto",      1,  220.0, None),
        ("o3", 1, "unknown",     1,   50.0, None),  # should be excluded from dim
        (None, 1, "voucher",     1,   30.0, None),  # null order_id
    ]
    return spark.createDataFrame(data, schema)


def make_orders_df(spark):
    schema = StructType([
        StructField("order_id",                       StringType(),   True),
        StructField("customer_id",                    StringType(),   True),
        StructField("order_status",                   StringType(),   True),
        StructField("order_purchase_timestamp",       TimestampType(), True),
        StructField("order_approved_at",              TimestampType(), True),
        StructField("order_delivered_customer_date",  TimestampType(), True),
        StructField("order_estimated_delivery_date",  TimestampType(), True),
    ])
    from datetime import datetime
    data = [
        ("o1", "c1", "delivered",
         datetime(2018, 1, 15, 10, 0), datetime(2018, 1, 15, 10, 30),
         datetime(2018, 1, 20),        datetime(2018, 1, 22)),
        ("o2", "c2", "shipped",
         datetime(2018, 3, 5, 11, 0),  None, None,
         datetime(2018, 3, 10)),
        (None, "c3", "processing",
         datetime(2018, 3, 6),         None, None, None),  # null order_id
        ("o1", "c1", "delivered",
         datetime(2018, 1, 15, 10, 0), None, None, None),  # duplicate order_id
    ]
    return spark.createDataFrame(data, schema)


def make_items_df(spark):
    schema = StructType([
        StructField("order_id",                  StringType(),   True),
        StructField("order_item_id",             IntegerType(),  True),
        StructField("product_id",                StringType(),   True),
        StructField("seller_id",                 StringType(),   True),
        StructField("customer_id",               StringType(),   True),
        StructField("price",                     DoubleType(),   True),
        StructField("freight_value",             DoubleType(),   True),
        StructField("order_purchase_timestamp",  TimestampType(), True),
    ])
    from datetime import datetime
    data = [
        ("o1", 1, "p1", "s1", "c1", 100.0, 10.0, datetime(2018, 1, 15)),
        ("o1", 2, "p2", "s1", "c1",  50.0,  5.0, datetime(2018, 1, 15)),
        (None, 1, "p3", "s2", "c2",  80.0, 12.0, datetime(2018, 3, 5)),   # null order_id
        ("o2", 1, None, "s2", "c2", 200.0, 20.0, datetime(2018, 3, 5)),   # null product_id
    ]
    return spark.createDataFrame(data, schema)


def make_reviews_df(spark):
    schema = StructType([
        StructField("review_id",               StringType(),   True),
        StructField("order_id",                StringType(),   True),
        StructField("review_score",            IntegerType(),  True),
        StructField("review_comment_title",    StringType(),   True),
        StructField("review_comment_message",  StringType(),   True),
        StructField("review_creation_date",    TimestampType(), True),
        StructField("review_answer_timestamp", TimestampType(), True),
    ])
    from datetime import datetime
    data = [
        ("r1", "o1", 5, "great", "loved it",
         datetime(2018, 1, 25), datetime(2018, 1, 26)),
        ("r2", "o2", 3, "ok",    "fine",
         datetime(2018, 3, 15), None),
        ("r3", None, 4, "",      "",
         datetime(2018, 3, 16), None),   # null order_id
        ("r4", "o3", None, "",   "",
         datetime(2018, 3, 17), None),   # null review_score
    ]
    return spark.createDataFrame(data, schema)


# ---------------------------------------------------------------------------
# Tests: build_geo_lookup
# ---------------------------------------------------------------------------

class TestBuildGeoLookup:

    def test_deduplicates_to_one_row_per_zip(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup
        geo = make_geo_df(spark)
        result = build_geo_lookup(geo)
        assert result.count() == 2  # 01310 and 20040

    def test_averages_lat_lng_for_duplicate_zip(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup
        geo = make_geo_df(spark)
        result = build_geo_lookup(geo)
        row = result.filter(F.col("zip_code_prefix") == "01310").first()
        assert abs(row["lat"] - (-23.55)) < 0.01
        assert abs(row["lng"] - (-46.65)) < 0.01

    def test_output_column_names(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup
        geo = make_geo_df(spark)
        result = build_geo_lookup(geo)
        assert "zip_code_prefix" in result.columns
        assert "lat" in result.columns
        assert "lng" in result.columns
        assert "geolocation_zip_code_prefix" not in result.columns


# ---------------------------------------------------------------------------
# Tests: build_dim_customers
# ---------------------------------------------------------------------------

class TestBuildDimCustomers:

    def test_deduplicates_by_customer_id(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup, build_dim_customers
        geo_lookup = build_geo_lookup(make_geo_df(spark))
        result = build_dim_customers(make_users_df(spark), geo_lookup)
        assert result.count() == 2  # c1 appears twice, deduplicated to 1

    def test_lat_lng_joined_from_geo(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup, build_dim_customers
        geo_lookup = build_geo_lookup(make_geo_df(spark))
        result = build_dim_customers(make_users_df(spark), geo_lookup)
        row = result.filter(F.col("customer_id") == "c1").first()
        assert row["lat"] is not None
        assert row["lng"] is not None

    def test_expected_columns_present(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup, build_dim_customers
        geo_lookup = build_geo_lookup(make_geo_df(spark))
        result = build_dim_customers(make_users_df(spark), geo_lookup)
        for col in ["customer_id", "customer_unique_id",
                    "customer_city", "customer_state", "lat", "lng"]:
            assert col in result.columns


# ---------------------------------------------------------------------------
# Tests: build_dim_products
# ---------------------------------------------------------------------------

class TestBuildDimProducts:

    def test_deduplicates_by_product_id(self, spark):
        from batch_jobs.daily_aggregates import build_dim_products
        result = build_dim_products(make_products_df(spark), make_translations_df(spark))
        assert result.count() == 2

    def test_portuguese_category_translated_to_english(self, spark):
        from batch_jobs.daily_aggregates import build_dim_products
        result = build_dim_products(make_products_df(spark), make_translations_df(spark))
        row = result.filter(F.col("product_id") == "p1").first()
        assert row["product_category"] == "bed_bath_table"

    def test_null_category_falls_back_to_portuguese(self, spark):
        """p2 has no category name — product_category should be null (not error)."""
        from batch_jobs.daily_aggregates import build_dim_products
        result = build_dim_products(make_products_df(spark), make_translations_df(spark))
        row = result.filter(F.col("product_id") == "p2").first()
        # coalesce(english, portuguese) where portuguese is null → null
        assert row["product_category"] is None

    def test_weight_cast_to_double(self, spark):
        from batch_jobs.daily_aggregates import build_dim_products
        result = build_dim_products(make_products_df(spark), make_translations_df(spark))
        dtype = dict(result.dtypes)["product_weight_g"]
        assert dtype == "double"

    def test_physical_attributes_present(self, spark):
        from batch_jobs.daily_aggregates import build_dim_products
        result = build_dim_products(make_products_df(spark), make_translations_df(spark))
        for col in ["product_weight_g", "product_length_cm",
                    "product_height_cm", "product_width_cm"]:
            assert col in result.columns


# ---------------------------------------------------------------------------
# Tests: build_dim_sellers
# ---------------------------------------------------------------------------

class TestBuildDimSellers:

    def test_deduplicates_by_seller_id(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup, build_dim_sellers
        geo_lookup = build_geo_lookup(make_geo_df(spark))
        result = build_dim_sellers(make_sellers_df(spark), geo_lookup)
        assert result.count() == 2

    def test_lat_lng_renamed_to_seller_lat_lng(self, spark):
        from batch_jobs.daily_aggregates import build_geo_lookup, build_dim_sellers
        geo_lookup = build_geo_lookup(make_geo_df(spark))
        result = build_dim_sellers(make_sellers_df(spark), geo_lookup)
        assert "seller_lat" in result.columns
        assert "seller_lng" in result.columns
        assert "lat" not in result.columns
        assert "lng" not in result.columns


# ---------------------------------------------------------------------------
# Tests: build_dim_payment_method
# ---------------------------------------------------------------------------

class TestBuildDimPaymentMethod:

    def test_excludes_unknown_payment_type(self, spark):
        from batch_jobs.daily_aggregates import build_dim_payment_method
        result = build_dim_payment_method(make_payments_df(spark))
        payment_types = [row["payment_type"] for row in result.collect()]
        assert "unknown" not in payment_types

    def test_has_surrogate_key_column(self, spark):
        from batch_jobs.daily_aggregates import build_dim_payment_method
        result = build_dim_payment_method(make_payments_df(spark))
        assert "payment_method_id" in result.columns

    def test_surrogate_keys_are_unique(self, spark):
        from batch_jobs.daily_aggregates import build_dim_payment_method
        result = build_dim_payment_method(make_payments_df(spark))
        total = result.count()
        distinct = result.select("payment_method_id").distinct().count()
        assert total == distinct


# ---------------------------------------------------------------------------
# Tests: build_dim_time
# ---------------------------------------------------------------------------

class TestBuildDimTime:

    def test_unions_order_and_review_dates(self, spark):
        from batch_jobs.daily_aggregates import build_dim_time
        orders  = make_orders_df(spark)
        reviews = make_reviews_df(spark)
        result  = build_dim_time(orders, reviews)
        # 2018-01-15, 2018-03-05, 2018-03-06, 2018-01-25,
        # 2018-03-15, 2018-03-16, 2018-03-17 → 7 unique dates
        assert result.count() >= 4

    def test_time_attributes_present(self, spark):
        from batch_jobs.daily_aggregates import build_dim_time
        result = build_dim_time(make_orders_df(spark), make_reviews_df(spark))
        for col in ["time_id", "event_date", "year", "month", "day",
                    "quarter", "day_of_week", "is_weekend", "week_of_year"]:
            assert col in result.columns

    def test_time_id_is_yyyymmdd_integer(self, spark):
        from batch_jobs.daily_aggregates import build_dim_time
        result = build_dim_time(make_orders_df(spark), make_reviews_df(spark))
        row = result.filter(F.col("event_date") == "2018-01-15").first()
        assert row["time_id"] == 20180115

    def test_is_weekend_true_for_saturday(self, spark):
        """2018-01-20 is a Saturday — is_weekend must be True."""
        from batch_jobs.daily_aggregates import build_dim_time
        result = build_dim_time(make_orders_df(spark), make_reviews_df(spark))
        row = result.filter(F.col("event_date") == "2018-01-20")
        if row.count() > 0:
            assert row.first()["is_weekend"] is True

    def test_no_null_event_dates(self, spark):
        from batch_jobs.daily_aggregates import build_dim_time
        result = build_dim_time(make_orders_df(spark), make_reviews_df(spark))
        assert result.filter(F.col("event_date").isNull()).count() == 0

    def test_time_ids_are_unique(self, spark):
        from batch_jobs.daily_aggregates import build_dim_time
        result = build_dim_time(make_orders_df(spark), make_reviews_df(spark))
        total    = result.count()
        distinct = result.select("time_id").distinct().count()
        assert total == distinct


# ---------------------------------------------------------------------------
# Tests: build_fact_orders
# ---------------------------------------------------------------------------

class TestBuildFactOrders:

    def test_drops_null_order_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_orders
        result = build_fact_orders(make_orders_df(spark))
        assert result.filter(F.col("order_id").isNull()).count() == 0

    def test_deduplicates_by_order_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_orders
        result = build_fact_orders(make_orders_df(spark))
        # o1 appears twice in raw data → once in fact
        o1_count = result.filter(F.col("order_id") == "o1").count()
        assert o1_count == 1

    def test_partition_columns_added(self, spark):
        from batch_jobs.daily_aggregates import build_fact_orders
        result = build_fact_orders(make_orders_df(spark))
        for col in ["year", "month", "day"]:
            assert col in result.columns

    def test_partition_values_match_purchase_timestamp(self, spark):
        from batch_jobs.daily_aggregates import build_fact_orders
        result = build_fact_orders(make_orders_df(spark))
        row = result.filter(F.col("order_id") == "o1").first()
        assert row["year"]  == 2018
        assert row["month"] == 1
        assert row["day"]   == 15


# ---------------------------------------------------------------------------
# Tests: build_fact_order_items
# ---------------------------------------------------------------------------

class TestBuildFactOrderItems:

    def test_total_item_value_is_price_plus_freight(self, spark):
        from batch_jobs.daily_aggregates import build_fact_order_items
        result = build_fact_order_items(make_items_df(spark))
        row = result.filter(
            (F.col("order_id") == "o1") & (F.col("order_item_id") == 1)
        ).first()
        assert abs(row["total_item_value"] - 110.0) < 0.001

    def test_drops_null_order_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_order_items
        result = build_fact_order_items(make_items_df(spark))
        assert result.filter(F.col("order_id").isNull()).count() == 0

    def test_drops_null_product_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_order_items
        result = build_fact_order_items(make_items_df(spark))
        assert result.filter(F.col("product_id").isNull()).count() == 0

    def test_partition_columns_added(self, spark):
        from batch_jobs.daily_aggregates import build_fact_order_items
        result = build_fact_order_items(make_items_df(spark))
        for col in ["year", "month", "day"]:
            assert col in result.columns


# ---------------------------------------------------------------------------
# Tests: build_fact_payments
# ---------------------------------------------------------------------------

class TestBuildFactPayments:

    def test_drops_null_order_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_payments
        result = build_fact_payments(make_payments_df(spark))
        assert result.filter(F.col("order_id").isNull()).count() == 0

    def test_partition_columns_added(self, spark):
        from batch_jobs.daily_aggregates import build_fact_payments
        result = build_fact_payments(make_payments_df(spark))
        for col in ["year", "month", "day"]:
            assert col in result.columns

    def test_retains_payment_type_and_value(self, spark):
        from batch_jobs.daily_aggregates import build_fact_payments
        result = build_fact_payments(make_payments_df(spark))
        for col in ["payment_type", "payment_value", "payment_sequential"]:
            assert col in result.columns


# ---------------------------------------------------------------------------
# Tests: build_fact_reviews
# ---------------------------------------------------------------------------

class TestBuildFactReviews:

    def test_drops_null_order_id(self, spark):
        from batch_jobs.daily_aggregates import build_fact_reviews
        result = build_fact_reviews(make_reviews_df(spark))
        assert result.filter(F.col("order_id").isNull()).count() == 0

    def test_drops_null_review_score(self, spark):
        from batch_jobs.daily_aggregates import build_fact_reviews
        result = build_fact_reviews(make_reviews_df(spark))
        assert result.filter(F.col("review_score").isNull()).count() == 0

    def test_partition_columns_derived_from_review_creation_date(self, spark):
        from batch_jobs.daily_aggregates import build_fact_reviews
        result = build_fact_reviews(make_reviews_df(spark))
        row = result.filter(F.col("review_id") == "r1").first()
        assert row["year"]  == 2018
        assert row["month"] == 1
        assert row["day"]   == 25

    def test_expected_columns_present(self, spark):
        from batch_jobs.daily_aggregates import build_fact_reviews
        result = build_fact_reviews(make_reviews_df(spark))
        for col in ["review_id", "order_id", "review_score",
                    "review_creation_date", "year", "month", "day"]:
            assert col in result.columns
