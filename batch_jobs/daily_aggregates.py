"""
batch_jobs/daily_aggregates.py

Builds the Gold layer star schema from the Silver layer.
Runs once daily (or manually) after the streaming job has populated Silver.

Responsibilities:
  1. Read all 5 Silver Parquet datasets
  2. Read 4 static CSVs (sellers, products, geolocation, translations)
     that never went through Kafka — they are slow-changing dimensions
  3. Build all dimension tables (dim_*)
  4. Build all fact tables (fact_*)
  5. Write everything to Gold as optimized Parquet
  6. Consolidate small files written by the streaming job (coalesce)

Why overwrite mode:
  The streaming job gives approximate real-time results. Late-arriving
  events land in Silver after the window closes. Each nightly batch run
  rebuilds Gold partitions with complete, corrected data — overwriting
  the approximate version from the previous run.

Run inside the Spark container via spark-submit:
  spark-submit \
    --master spark://spark-master:7077 \
    /opt/batch_jobs/daily_aggregates.py

Dependencies:
  - Silver layer populated by streaming_job.py
  - Static CSVs mounted at /opt/data/olist/
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

from config.settings import (
    WAREHOUSE_PATH,
    DATA_DIR,
    SHUFFLE_PARTITIONS,
    COALESCE_FILES,
)

# ─────────────────────────────────────────────────────────────
# SECTION 1: DERIVED PATHS
# ─────────────────────────────────────────────────────────────

SILVER_PATH = f"{WAREHOUSE_PATH}/silver"
GOLD_PATH   = f"{WAREHOUSE_PATH}/gold"

# Static CSV paths — dimensions not captured as Kafka events
SELLERS_CSV      = f"{DATA_DIR}/olist_sellers_dataset.csv"
PRODUCTS_CSV     = f"{DATA_DIR}/olist_products_dataset.csv"
GEO_CSV          = f"{DATA_DIR}/olist_geolocation_dataset.csv"
TRANSLATIONS_CSV = f"{DATA_DIR}/product_category_name_translation.csv"


# ─────────────────────────────────────────────────────────────
# SECTION 2: SPARK SESSION
# ─────────────────────────────────────────────────────────────

def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommercePipelineBatch")
        # Batch jobs can use more shuffle partitions than streaming.
        # 20 is reasonable for our dataset size on a 2-core worker.
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        # Overwrite only the specific partitions being written,
        # not the entire table. Critical for incremental daily runs.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────
# SECTION 3: READ SILVER LAYER
#
# All 5 Silver datasets are read as batch DataFrames (not streams).
# The streaming job has already cleaned and typed them — no further
# parsing needed here.
#
# Static CSVs are read with headers and schema inference. These are
# small files (< 5MB each) so inference cost is negligible.
# ─────────────────────────────────────────────────────────────

def read_silver(spark):
    print("[INFO] Reading Silver layer...")
    orders   = spark.read.parquet(f"{SILVER_PATH}/order_events")
    items    = spark.read.parquet(f"{SILVER_PATH}/cart_events")
    payments = spark.read.parquet(f"{SILVER_PATH}/payment_events")
    users    = spark.read.parquet(f"{SILVER_PATH}/user_events")
    reviews  = spark.read.parquet(f"{SILVER_PATH}/review_events")

    print(f"  orders:   {orders.count():,} rows")
    print(f"  items:    {items.count():,} rows")
    print(f"  payments: {payments.count():,} rows")
    print(f"  users:    {users.count():,} rows")
    print(f"  reviews:  {reviews.count():,} rows")

    return orders, items, payments, users, reviews


def read_static_csvs(spark):
    print("[INFO] Reading static dimension CSVs...")

    sellers = spark.read.option("header", True).csv(SELLERS_CSV)
    products = spark.read.option("header", True).csv(PRODUCTS_CSV)
    geo = spark.read.option("header", True).csv(GEO_CSV)
    translations = spark.read.option("header", True).option("encoding", "UTF-8-BOM").csv(TRANSLATIONS_CSV)

    print(f"  sellers:      {sellers.count():,} rows")
    print(f"  products:     {products.count():,} rows")
    print(f"  geolocation:  {geo.count():,} rows")
    print(f"  translations: {translations.count():,} rows")

    return sellers, products, geo, translations


# ─────────────────────────────────────────────────────────────
# SECTION 4: BUILD GEOLOCATION LOOKUP
#
# olist_geolocation has 1,000,163 rows but only 19,015 unique
# zip codes — ~52 coordinate pairs per zip (multiple GPS readings).
#
# We deduplicate by averaging lat/lng per zip code to get one
# representative coordinate per zip. This lookup is then joined
# to both dim_customers and dim_sellers to enrich them with
# geographic coordinates for distance-based analytics.
# ─────────────────────────────────────────────────────────────

def build_geo_lookup(geo):
    print("[INFO] Building geolocation lookup (avg lat/lng per zip)...")
    return (
        geo
        .withColumn("lat", F.col("geolocation_lat").cast(DoubleType()))
        .withColumn("lng", F.col("geolocation_lng").cast(DoubleType()))
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            F.avg("lat").alias("lat"),
            F.avg("lng").alias("lng"),
        )
        .withColumnRenamed("geolocation_zip_code_prefix", "zip_code_prefix")
    )


# ─────────────────────────────────────────────────────────────
# SECTION 5: BUILD DIMENSION TABLES
# ─────────────────────────────────────────────────────────────

def build_dim_customers(users, geo_lookup):
    """
    dim_customers — who placed orders.

    Enriched with lat/lng from geolocation via zip code join.
    Left join ensures customers without a matching zip code are
    still included (lat/lng will be null for them).

    customer_id      → per-order ID (Olist creates a new one per order)
    customer_unique_id → true unique customer identifier across orders
    """
    print("[INFO] Building dim_customers...")
    return (
        users
        .select(
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
            "customer_zip_code_prefix",
        )
        .join(
            geo_lookup,
            users["customer_zip_code_prefix"] == geo_lookup["zip_code_prefix"],
            how="left"
        )
        .drop("zip_code_prefix")
        .dropDuplicates(["customer_id"])
    )


def build_dim_products(products, translations):
    """
    dim_products — what was sold.

    Joined with category translations to replace Portuguese category
    names with English equivalents. Product physical attributes
    (weight, dimensions) are preserved — required for:
      - Category-level freight efficiency analysis
      - Weight vs freight cost correlation analysis

    product_name_lenght and product_description_lenght are kept
    as-is (Olist's typo in the column name) to match source data.
    """
    print("[INFO] Building dim_products...")
    return (
        products
        .join(
            translations,
            products["product_category_name"] == translations["product_category_name"],
            how="left"
        )
        .select(
            products["product_id"],
            # Use English name where available, fall back to Portuguese
            F.coalesce(
                F.col("product_category_name_english"),
                products["product_category_name"]
            ).alias("product_category"),
            # Physical attributes — critical for freight analytics
            F.col("product_weight_g").cast(DoubleType()),
            F.col("product_length_cm").cast(DoubleType()),
            F.col("product_height_cm").cast(DoubleType()),
            F.col("product_width_cm").cast(DoubleType()),
            F.col("product_photos_qty").cast(IntegerType()),
            F.col("product_name_lenght").cast(IntegerType()),
            F.col("product_description_lenght").cast(IntegerType()),
        )
        .dropDuplicates(["product_id"])
    )


def build_dim_sellers(sellers, geo_lookup):
    """
    dim_sellers — who fulfilled orders.

    Enriched with lat/lng from geolocation via zip code join.
    Used for:
      - Seller quality ranking by review score
      - Seller delivery performance analysis
      - Freight cost vs distance (seller lat/lng - customer lat/lng)
    """
    print("[INFO] Building dim_sellers...")
    return (
        sellers
        .join(
            geo_lookup,
            sellers["seller_zip_code_prefix"] == geo_lookup["zip_code_prefix"],
            how="left"
        )
        .select(
            sellers["seller_id"],
            sellers["seller_city"],
            sellers["seller_state"],
            sellers["seller_zip_code_prefix"],
            F.col("lat").alias("seller_lat"),
            F.col("lng").alias("seller_lng"),
        )
        .dropDuplicates(["seller_id"])
    )


def build_dim_payment_method(payments):
    """
    dim_payment_method — how orders were paid.

    Distinct combinations of payment_type and payment_installments.
    A surrogate key is generated because there is no natural primary
    key — payment_type alone is not unique (same type can have
    different installment counts).

    payment_types seen in data:
      credit_card, boleto, voucher, debit_card
    """
    print("[INFO] Building dim_payment_method...")
    distinct_payments = (
        payments
        .select("payment_type", "payment_installments")
        .dropDuplicates()
        .filter(F.col("payment_type") != "unknown")
    )

    # Generate surrogate key: monotonically_increasing_id gives a
    # unique long integer per row. Not sequential, but guaranteed unique.
    return distinct_payments.withColumn(
        "payment_method_id",
        F.monotonically_increasing_id()
    ).select("payment_method_id", "payment_type", "payment_installments")


def build_dim_time(orders, reviews):
    """
    dim_time — when events happened.

    Collects all unique timestamps from orders and reviews, then
    extracts rich time attributes from each. Analysts can join any
    fact table to dim_time and immediately filter by weekend, quarter,
    day of week — without writing date extraction logic in every query.

    One row per unique date (truncated to day level).
    """
    print("[INFO] Building dim_time...")

    # Collect all unique event dates from both fact sources
    order_dates = orders.select(
        F.to_date("order_purchase_timestamp").alias("event_date")
    )
    review_dates = reviews.select(
        F.to_date("review_creation_date").alias("event_date")
    )

    all_dates = order_dates.union(review_dates).dropDuplicates(["event_date"])

    return (
        all_dates
        .filter(F.col("event_date").isNotNull())
        .withColumn("year",        F.year("event_date"))
        .withColumn("month",       F.month("event_date"))
        .withColumn("day",         F.dayofmonth("event_date"))
        .withColumn("quarter",     F.quarter("event_date"))
        .withColumn("day_of_week", F.date_format("event_date", "EEEE"))
        .withColumn("is_weekend",
            F.dayofweek("event_date").isin([1, 7])  # 1=Sunday, 7=Saturday
        )
        .withColumn("week_of_year", F.weekofyear("event_date"))
        # Surrogate key: integer YYYYMMDD — readable and unique
        .withColumn(
            "time_id",
            F.date_format("event_date", "yyyyMMdd").cast(IntegerType())
        )
        .select(
            "time_id", "event_date", "year", "month", "day",
            "quarter", "day_of_week", "is_weekend", "week_of_year"
        )
        .orderBy("event_date")
    )


# ─────────────────────────────────────────────────────────────
# SECTION 6: BUILD FACT TABLES
#
# Fact tables contain measurements (price, freight, score) and
# foreign keys pointing to dimension tables. They are partitioned
# by year/month/day for efficient date-range queries.
#
# Each fact table adds partition columns derived from its primary
# event timestamp. The batch job overwrites only the partitions
# it touches (dynamic partition overwrite) so historical data
# from previous runs is preserved.
# ─────────────────────────────────────────────────────────────

def build_fact_orders(orders):
    """
    fact_orders — one row per order.

    Grain: one order = one row.
    Contains order lifecycle timestamps (purchase → approval → delivery)
    which drive delivery performance and SLA analytics.
    """
    print("[INFO] Building fact_orders...")
    return (
        orders
        .select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            # Partition columns
            F.year("order_purchase_timestamp").alias("year"),
            F.month("order_purchase_timestamp").alias("month"),
            F.dayofmonth("order_purchase_timestamp").alias("day"),
        )
        .dropDuplicates(["order_id"])
        .filter(F.col("order_id").isNotNull())
    )


def build_fact_order_items(items):
    """
    fact_order_items — one row per line item per order.

    Grain: (order_id, order_item_id) — composite primary key.
    Contains price and freight_value — the core revenue metrics.
    Links to dim_products and dim_sellers for category and seller analytics.

    Key analytics enabled:
      - Revenue per product category (join dim_products)
      - Category-level freight efficiency (price/freight by category)
      - Weight vs freight correlation (join dim_products.product_weight_g)
      - Seller revenue ranking (join dim_sellers)
    """
    print("[INFO] Building fact_order_items...")
    return (
        items
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "customer_id",
            "price",
            "freight_value",
            # Derived: total item cost including shipping
            (F.col("price") + F.col("freight_value")).alias("total_item_value"),
            # Partition columns
            F.year("order_purchase_timestamp").alias("year"),
            F.month("order_purchase_timestamp").alias("month"),
            F.dayofmonth("order_purchase_timestamp").alias("day"),
        )
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("product_id").isNotNull())
    )


def build_fact_payments(payments):
    """
    fact_payments — one row per payment record per order.

    Grain: (order_id, payment_sequential).
    An order can have multiple payment rows when a customer uses
    multiple payment methods (e.g. voucher + credit card).

    Key analytics enabled:
      - Payment method breakdown and revenue by method
      - Installment usage patterns
      - Average order value by payment type
    """
    print("[INFO] Building fact_payments...")
    return (
        payments
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            # Partition columns
            F.year("order_purchase_timestamp").alias("year"),
            F.month("order_purchase_timestamp").alias("month"),
            F.dayofmonth("order_purchase_timestamp").alias("day"),
        )
        .filter(F.col("order_id").isNotNull())
    )


def build_fact_reviews(reviews):
    """
    fact_reviews — one row per customer review.

    Grain: review_id (one review per order in this dataset).
    Contains review_score (1-5) and optional comment text.
    review_creation_date and review_answer_timestamp enable
    response time analysis.

    Key analytics enabled:
      - Average review score per product category
        (join fact_order_items → dim_products via order_id)
      - Seller quality ranking by review score
        (join fact_order_items → dim_sellers via order_id)
      - Review response time (answer_timestamp - creation_date)
      - Satisfaction trend over time (avg score by month)
    """
    print("[INFO] Building fact_reviews...")
    return (
        reviews
        .select(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
            # Partition columns
            F.year("review_creation_date").alias("year"),
            F.month("review_creation_date").alias("month"),
            F.dayofmonth("review_creation_date").alias("day"),
        )
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("review_score").isNotNull())
    )


# ─────────────────────────────────────────────────────────────
# SECTION 7: WRITE GOLD LAYER
#
# Two write patterns:
#
# Dimensions → no partitioning, single overwrite of entire table.
#   They are small (< 100k rows), rebuilt fully each run from
#   source CSVs, and small enough to broadcast in joins.
#
# Facts → partitioned by year/month/day, dynamic overwrite.
#   Only the partitions present in today's data are overwritten.
#   Historical partitions from previous runs are untouched.
# ─────────────────────────────────────────────────────────────

def write_dimension(df, name):
    path = f"{GOLD_PATH}/{name}"
    print(f"[INFO] Writing {name} → {path}")
    (
        df
        .coalesce(1)          # one file per dimension table is fine (they're small)
        .write
        .mode("overwrite")
        .parquet(path)
    )
    print(f"  Done: {df.count():,} rows")


def write_fact(df, name):
    path = f"{GOLD_PATH}/{name}"
    print(f"[INFO] Writing {name} → {path}")
    (
        df
        .repartition(COALESCE_FILES, "year", "month", "day")
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(path)
    )
    print(f"  Done: {df.count():,} rows")


# ─────────────────────────────────────────────────────────────
# SECTION 8: CONSOLIDATE SMALL FILES
#
# The streaming job writes one Parquet file per micro-batch per
# partition (every 30 seconds = 2,880 files/day for one topic).
# Reading 2,880 files is far slower than reading 4 large files.
#
# This function reads a Silver partition back and rewrites it as
# COALESCE_FILES larger files. Run after Gold is built.
#
# This only affects Silver — Gold is already written with
# repartition() which controls file count directly.
# ─────────────────────────────────────────────────────────────

def consolidate_silver_files(spark, topic, year, month, day):
    partition_path = (
        f"{SILVER_PATH}/{topic}"
        f"/year={year}/month={month}/day={day}"
    )
    print(f"[INFO] Consolidating Silver files: {partition_path}")
    try:
        df = spark.read.parquet(partition_path)
        count = df.count()
        (
            df
            .coalesce(COALESCE_FILES)
            .write
            .mode("overwrite")
            .parquet(partition_path)
        )
        print(f"  Consolidated {count:,} rows into {COALESCE_FILES} files")
    except Exception as e:
        print(f"  [WARN] Could not consolidate {partition_path}: {e}")


# ─────────────────────────────────────────────────────────────
# SECTION 9: MAIN
# ─────────────────────────────────────────────────────────────

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("  E-Commerce Pipeline — Daily Batch Job")
    print("=" * 60)

    # ── Read inputs ───────────────────────────────────────────
    orders, items, payments, users, reviews = read_silver(spark)
    sellers, products, geo, translations = read_static_csvs(spark)

    # ── Shared lookup ─────────────────────────────────────────
    geo_lookup = build_geo_lookup(geo)
    # Cache geo_lookup — it's joined twice (customers + sellers)
    geo_lookup.cache()

    # ── Build dimensions ──────────────────────────────────────
    dim_customers      = build_dim_customers(users, geo_lookup)
    dim_products       = build_dim_products(products, translations)
    dim_sellers        = build_dim_sellers(sellers, geo_lookup)
    dim_payment_method = build_dim_payment_method(payments)
    dim_time           = build_dim_time(orders, reviews)

    # ── Build facts ───────────────────────────────────────────
    fact_orders      = build_fact_orders(orders)
    fact_order_items = build_fact_order_items(items)
    fact_payments    = build_fact_payments(payments)
    fact_reviews     = build_fact_reviews(reviews)

    # ── Write Gold dimensions ─────────────────────────────────
    write_dimension(dim_customers,      "dim_customers")
    write_dimension(dim_products,       "dim_products")
    write_dimension(dim_sellers,        "dim_sellers")
    write_dimension(dim_payment_method, "dim_payment_method")
    write_dimension(dim_time,           "dim_time")

    # ── Write Gold facts ──────────────────────────────────────
    write_fact(fact_orders,      "fact_orders")
    write_fact(fact_order_items, "fact_order_items")
    write_fact(fact_payments,    "fact_payments")
    write_fact(fact_reviews,     "fact_reviews")

    # ── Consolidate Silver small files for yesterday ──────────
    # In production this would use the actual run date - 1.
    # Here we consolidate across the full Silver date range.
    print("[INFO] Consolidating Silver small files...")
    from datetime import date, timedelta
    yesterday = date.today() - timedelta(days=1)
    for topic in ["order_events", "cart_events", "payment_events",
                  "user_events", "review_events"]:
        consolidate_silver_files(
            spark, topic,
            yesterday.year, yesterday.month, yesterday.day
        )

    geo_lookup.unpersist()

    print("=" * 60)
    print("  Batch job complete. Gold layer is ready.")
    print(f"  Gold path: {GOLD_PATH}")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
