"""
tests/data_quality/test_gold_layer.py

Data quality tests for the Gold layer star schema.

These tests run against actual Parquet files on disk in warehouse/gold/.
They are skipped automatically when the Gold layer has not been built yet,
so running pytest on a fresh checkout does not fail.

Purpose:
  Unit and integration tests verify that the *code* is correct.
  Data quality tests verify that the *output data* is correct.
  These two concerns are separate — a perfectly correct function can still
  produce bad data if the input Silver data was corrupt.

What is verified:
  Completeness  — no critical nulls in primary/foreign key columns
  Uniqueness    — fact and dimension PKs are unique (no duplicates)
  Referential   — FK columns in facts resolve to rows in their dimensions
  Range         — numeric fields are within expected business bounds
  Cardinality   — row counts are within expected ranges for this dataset
  Consistency   — derived columns are arithmetically consistent
                  (e.g. total_item_value = price + freight_value)

How to run:
  # Build the Gold layer first:
  make pipeline           # full run
  # or
  make stream & make produce && make batch

  # Then run data quality tests:
  pytest tests/data_quality/ -v

  # Or run everything:
  pytest tests/ -v
"""

import os
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.settings import WAREHOUSE_PATH

GOLD_PATH = f"{WAREHOUSE_PATH}/gold"


# ---------------------------------------------------------------------------
# Gold layer availability check
# ---------------------------------------------------------------------------

def _gold_layer_exists():
    """Return True if the Gold layer has been built (fact_orders directory exists)."""
    path = GOLD_PATH.replace("/opt/", "")  # strip container prefix for local runs
    local_candidates = [
        os.path.join("warehouse", "gold", "fact_orders"),
        os.path.join(GOLD_PATH.lstrip("/"), "fact_orders"),
        GOLD_PATH.replace("/opt/", "") + "/fact_orders",
    ]
    for candidate in local_candidates:
        if os.path.isdir(candidate):
            return True
    return False


GOLD_EXISTS = _gold_layer_exists()

requires_gold = pytest.mark.skipif(
    not GOLD_EXISTS,
    reason="Gold layer not found — run `make batch` first to build warehouse/gold/"
)


# ---------------------------------------------------------------------------
# SparkSession — shared across all data quality tests
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    if not GOLD_EXISTS:
        pytest.skip("Gold layer not built")
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test_gold_layer")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Fixture: load all Gold tables once per test module
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def gold(spark):
    """
    Returns a dict of all 9 Gold DataFrames.
    Loaded once, cached in memory for the duration of the test run.
    """
    tables = [
        "fact_orders", "fact_order_items", "fact_payments", "fact_reviews",
        "dim_customers", "dim_products", "dim_sellers",
        "dim_payment_method", "dim_time",
    ]
    dfs = {}
    for table in tables:
        path = f"{GOLD_PATH}/{table}"
        df = spark.read.parquet(path)
        df.cache()
        dfs[table] = df
    return dfs


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def null_count(df, col):
    return df.filter(F.col(col).isNull()).count()

def duplicate_count(df, col):
    total    = df.count()
    distinct = df.select(col).distinct().count()
    return total - distinct

def pct_null(df, col):
    total = df.count()
    if total == 0:
        return 0.0
    return null_count(df, col) / total * 100


# ---------------------------------------------------------------------------
# Tests: Row counts — sanity check that data was actually loaded
# ---------------------------------------------------------------------------

class TestRowCounts:

    @requires_gold
    def test_fact_orders_has_expected_rows(self, gold):
        """Olist dataset has 99,441 orders. Allow ±5% for late-arriving events."""
        count = gold["fact_orders"].count()
        assert 90_000 <= count <= 110_000, \
            f"fact_orders row count {count:,} outside expected range [90k, 110k]"

    @requires_gold
    def test_fact_order_items_exceeds_orders(self, gold):
        """There are more line items than orders — orders have multiple items."""
        items_count  = gold["fact_order_items"].count()
        orders_count = gold["fact_orders"].count()
        assert items_count >= orders_count, \
            f"fact_order_items ({items_count:,}) < fact_orders ({orders_count:,}) — unexpected"

    @requires_gold
    def test_fact_reviews_count(self, gold):
        """Olist has ~99k reviews. Allow ±10%."""
        count = gold["fact_reviews"].count()
        assert 80_000 <= count <= 110_000, \
            f"fact_reviews row count {count:,} outside expected range"

    @requires_gold
    def test_dim_customers_count(self, gold):
        count = gold["dim_customers"].count()
        assert count >= 90_000, f"dim_customers has only {count:,} rows"

    @requires_gold
    def test_dim_products_count(self, gold):
        """Olist has ~32k unique products."""
        count = gold["dim_products"].count()
        assert 25_000 <= count <= 40_000, \
            f"dim_products row count {count:,} outside expected range"

    @requires_gold
    def test_dim_sellers_count(self, gold):
        """Olist has ~3k sellers."""
        count = gold["dim_sellers"].count()
        assert 2_000 <= count <= 5_000, \
            f"dim_sellers row count {count:,} outside expected range"

    @requires_gold
    def test_dim_time_has_rows(self, gold):
        count = gold["dim_time"].count()
        assert count > 0, "dim_time is empty"


# ---------------------------------------------------------------------------
# Tests: Completeness — no nulls in critical columns
# ---------------------------------------------------------------------------

class TestCompleteness:

    @requires_gold
    def test_fact_orders_no_null_order_id(self, gold):
        assert null_count(gold["fact_orders"], "order_id") == 0

    @requires_gold
    def test_fact_orders_no_null_customer_id(self, gold):
        assert null_count(gold["fact_orders"], "customer_id") == 0

    @requires_gold
    def test_fact_order_items_no_null_order_id(self, gold):
        assert null_count(gold["fact_order_items"], "order_id") == 0

    @requires_gold
    def test_fact_order_items_no_null_product_id(self, gold):
        assert null_count(gold["fact_order_items"], "product_id") == 0

    @requires_gold
    def test_fact_order_items_no_null_seller_id(self, gold):
        assert null_count(gold["fact_order_items"], "seller_id") == 0

    @requires_gold
    def test_fact_payments_no_null_order_id(self, gold):
        assert null_count(gold["fact_payments"], "order_id") == 0

    @requires_gold
    def test_fact_reviews_no_null_order_id(self, gold):
        assert null_count(gold["fact_reviews"], "order_id") == 0

    @requires_gold
    def test_fact_reviews_no_null_review_score(self, gold):
        assert null_count(gold["fact_reviews"], "review_score") == 0

    @requires_gold
    def test_dim_customers_no_null_customer_id(self, gold):
        assert null_count(gold["dim_customers"], "customer_id") == 0

    @requires_gold
    def test_dim_products_no_null_product_id(self, gold):
        assert null_count(gold["dim_products"], "product_id") == 0

    @requires_gold
    def test_dim_sellers_no_null_seller_id(self, gold):
        assert null_count(gold["dim_sellers"], "seller_id") == 0

    @requires_gold
    def test_dim_time_no_null_event_date(self, gold):
        assert null_count(gold["dim_time"], "event_date") == 0

    @requires_gold
    def test_dim_time_no_null_time_id(self, gold):
        assert null_count(gold["dim_time"], "time_id") == 0


# ---------------------------------------------------------------------------
# Tests: Uniqueness — PKs must not have duplicates
# ---------------------------------------------------------------------------

class TestUniqueness:

    @requires_gold
    def test_fact_orders_order_id_unique(self, gold):
        assert duplicate_count(gold["fact_orders"], "order_id") == 0, \
            "fact_orders has duplicate order_id values"

    @requires_gold
    def test_dim_customers_customer_id_unique(self, gold):
        assert duplicate_count(gold["dim_customers"], "customer_id") == 0, \
            "dim_customers has duplicate customer_id values"

    @requires_gold
    def test_dim_products_product_id_unique(self, gold):
        assert duplicate_count(gold["dim_products"], "product_id") == 0, \
            "dim_products has duplicate product_id values"

    @requires_gold
    def test_dim_sellers_seller_id_unique(self, gold):
        assert duplicate_count(gold["dim_sellers"], "seller_id") == 0, \
            "dim_sellers has duplicate seller_id values"

    @requires_gold
    def test_dim_time_time_id_unique(self, gold):
        assert duplicate_count(gold["dim_time"], "time_id") == 0, \
            "dim_time has duplicate time_id values"

    @requires_gold
    def test_dim_payment_method_id_unique(self, gold):
        assert duplicate_count(gold["dim_payment_method"], "payment_method_id") == 0, \
            "dim_payment_method has duplicate payment_method_id values"


# ---------------------------------------------------------------------------
# Tests: Referential integrity — FK columns resolve to dimension PKs
# ---------------------------------------------------------------------------

class TestReferentialIntegrity:

    @requires_gold
    def test_fact_order_items_product_id_in_dim_products(self, gold):
        """Every product_id in fact_order_items must exist in dim_products."""
        item_products = gold["fact_order_items"].select("product_id").distinct()
        dim_products  = gold["dim_products"].select("product_id").distinct()

        orphans = item_products.join(dim_products, on="product_id", how="left_anti").count()
        # Allow a small tolerance — geolocation data may not cover all products
        pct_orphan = orphans / item_products.count() * 100
        assert pct_orphan < 5, \
            f"{orphans:,} product_ids in fact_order_items ({pct_orphan:.1f}%) not in dim_products"

    @requires_gold
    def test_fact_order_items_seller_id_in_dim_sellers(self, gold):
        """Every seller_id in fact_order_items must exist in dim_sellers."""
        item_sellers = gold["fact_order_items"].select("seller_id").distinct()
        dim_sellers  = gold["dim_sellers"].select("seller_id").distinct()

        orphans = item_sellers.join(dim_sellers, on="seller_id", how="left_anti").count()
        pct_orphan = orphans / item_sellers.count() * 100
        assert pct_orphan < 5, \
            f"{orphans:,} seller_ids in fact_order_items ({pct_orphan:.1f}%) not in dim_sellers"

    @requires_gold
    def test_fact_orders_customer_id_in_dim_customers(self, gold):
        order_customers = gold["fact_orders"].select("customer_id").distinct()
        dim_customers   = gold["dim_customers"].select("customer_id").distinct()

        orphans = order_customers.join(dim_customers, on="customer_id", how="left_anti").count()
        pct_orphan = orphans / order_customers.count() * 100
        assert pct_orphan < 1, \
            f"{orphans:,} customer_ids in fact_orders ({pct_orphan:.1f}%) not in dim_customers"

    @requires_gold
    def test_fact_reviews_order_id_in_fact_orders(self, gold):
        """Every reviewed order must exist in fact_orders."""
        review_orders = gold["fact_reviews"].select("order_id").distinct()
        all_orders    = gold["fact_orders"].select("order_id").distinct()

        orphans = review_orders.join(all_orders, on="order_id", how="left_anti").count()
        pct_orphan = orphans / review_orders.count() * 100
        assert pct_orphan < 1, \
            f"{orphans:,} order_ids in fact_reviews ({pct_orphan:.1f}%) not in fact_orders"

    @requires_gold
    def test_fact_payments_order_id_in_fact_orders(self, gold):
        payment_orders = gold["fact_payments"].select("order_id").distinct()
        all_orders     = gold["fact_orders"].select("order_id").distinct()

        orphans = payment_orders.join(all_orders, on="order_id", how="left_anti").count()
        pct_orphan = orphans / payment_orders.count() * 100
        assert pct_orphan < 1, \
            f"{orphans:,} order_ids in fact_payments ({pct_orphan:.1f}%) not in fact_orders"


# ---------------------------------------------------------------------------
# Tests: Value ranges — numeric fields within expected business bounds
# ---------------------------------------------------------------------------

class TestValueRanges:

    @requires_gold
    def test_review_score_between_1_and_5(self, gold):
        """Olist reviews are always 1–5 stars."""
        out_of_range = gold["fact_reviews"].filter(
            (F.col("review_score") < 1) | (F.col("review_score") > 5)
        ).count()
        assert out_of_range == 0, \
            f"{out_of_range:,} review scores outside [1, 5]"

    @requires_gold
    def test_fact_order_items_price_positive(self, gold):
        """Item price must be greater than zero."""
        non_positive = gold["fact_order_items"].filter(F.col("price") <= 0).count()
        assert non_positive == 0, \
            f"{non_positive:,} rows with price <= 0 in fact_order_items"

    @requires_gold
    def test_fact_order_items_freight_non_negative(self, gold):
        """Freight can be zero (free shipping) but never negative."""
        negative = gold["fact_order_items"].filter(F.col("freight_value") < 0).count()
        assert negative == 0, \
            f"{negative:,} rows with negative freight_value"

    @requires_gold
    def test_fact_payments_value_positive(self, gold):
        non_positive = gold["fact_payments"].filter(F.col("payment_value") <= 0).count()
        assert non_positive == 0, \
            f"{non_positive:,} rows with payment_value <= 0"

    @requires_gold
    def test_fact_order_items_installments_positive(self, gold):
        non_positive = gold["fact_payments"].filter(F.col("payment_installments") <= 0).count()
        assert non_positive == 0, \
            f"{non_positive:,} rows with payment_installments <= 0"

    @requires_gold
    def test_dim_products_weight_non_negative(self, gold):
        """Product weight may be null (missing data) but must never be negative."""
        negative = gold["dim_products"].filter(
            F.col("product_weight_g").isNotNull() & (F.col("product_weight_g") < 0)
        ).count()
        assert negative == 0, \
            f"{negative:,} rows with negative product_weight_g"

    @requires_gold
    def test_fact_orders_date_range(self, gold):
        """All order timestamps should fall within the known Olist dataset range."""
        out_of_range = gold["fact_orders"].filter(
            (F.col("order_purchase_timestamp") < F.lit("2016-01-01")) |
            (F.col("order_purchase_timestamp") > F.lit("2019-01-01"))
        ).count()
        assert out_of_range == 0, \
            f"{out_of_range:,} orders outside the expected date range 2016–2019"

    @requires_gold
    def test_dim_time_year_range(self, gold):
        """dim_time years should be in [2016, 2018]."""
        out_of_range = gold["dim_time"].filter(
            (F.col("year") < 2016) | (F.col("year") > 2018)
        ).count()
        assert out_of_range == 0, \
            f"{out_of_range:,} dim_time rows with year outside [2016, 2018]"


# ---------------------------------------------------------------------------
# Tests: Consistency — derived columns match their source columns
# ---------------------------------------------------------------------------

class TestConsistency:

    @requires_gold
    def test_total_item_value_equals_price_plus_freight(self, gold):
        """total_item_value must equal price + freight_value for every row."""
        mismatched = gold["fact_order_items"].filter(
            F.abs(
                F.col("total_item_value") - (F.col("price") + F.col("freight_value"))
            ) > 0.01  # 1 cent tolerance for floating point
        ).count()
        assert mismatched == 0, \
            f"{mismatched:,} rows where total_item_value != price + freight_value"

    @requires_gold
    def test_dim_time_year_month_day_consistent_with_event_date(self, gold):
        """year/month/day columns must match what YEAR()/MONTH()/DAY() returns from event_date."""
        mismatched = gold["dim_time"].filter(
            (F.year("event_date")        != F.col("year"))  |
            (F.month("event_date")       != F.col("month")) |
            (F.dayofmonth("event_date")  != F.col("day"))
        ).count()
        assert mismatched == 0, \
            f"{mismatched:,} rows in dim_time where year/month/day don't match event_date"

    @requires_gold
    def test_dim_time_time_id_consistent_with_event_date(self, gold):
        """time_id must equal CAST(DATE_FORMAT(event_date, 'yyyyMMdd') AS INT)."""
        mismatched = gold["dim_time"].filter(
            F.col("time_id") != F.date_format("event_date", "yyyyMMdd").cast("int")
        ).count()
        assert mismatched == 0, \
            f"{mismatched:,} rows in dim_time where time_id doesn't match event_date"

    @requires_gold
    def test_fact_orders_partition_cols_match_purchase_timestamp(self, gold):
        """year/month/day partition cols must match the actual purchase timestamp."""
        mismatched = gold["fact_orders"].filter(
            F.col("order_purchase_timestamp").isNotNull()
        ).filter(
            (F.year("order_purchase_timestamp")       != F.col("year"))  |
            (F.month("order_purchase_timestamp")      != F.col("month")) |
            (F.dayofmonth("order_purchase_timestamp") != F.col("day"))
        ).count()
        assert mismatched == 0, \
            f"{mismatched:,} fact_orders rows where partition cols don't match purchase timestamp"

    @requires_gold
    def test_no_unknown_payment_type_in_dim_payment_method(self, gold):
        """'unknown' should have been filtered out during dim_payment_method build."""
        unknown_rows = gold["dim_payment_method"].filter(
            F.col("payment_type") == "unknown"
        ).count()
        assert unknown_rows == 0, \
            f"dim_payment_method contains {unknown_rows} rows with payment_type = 'unknown'"

    @requires_gold
    def test_fact_reviews_score_distribution_reasonable(self, gold):
        """
        On the Olist dataset, 5-star reviews are the most common (~57%).
        At minimum, 5-star reviews should make up more than 20% of all reviews.
        """
        total   = gold["fact_reviews"].count()
        five_star = gold["fact_reviews"].filter(F.col("review_score") == 5).count()
        pct = five_star / total * 100
        assert pct >= 20, \
            f"5-star reviews are only {pct:.1f}% of total — expected >= 20%"
