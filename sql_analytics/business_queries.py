"""
sql_analytics/business_queries.py

Final layer of the pipeline. Runs all business analytics queries
against the Gold layer star schema using Spark SQL.

For every query:
  - Option A: result.show()   → prints preview to terminal immediately
  - Option B: result.write()  → saves full result as Parquet to warehouse/results/

Results are stored at:
  warehouse/results/<query_name>/

Run inside the Spark container:
  spark-submit \
    --master spark://spark-master:7077 \
    /opt/sql_analytics/business_queries.py

Dependencies:
  - Gold layer fully built by batch_jobs/daily_aggregates.py
  - All Gold tables must exist under /opt/warehouse/gold/
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.settings import (
    WAREHOUSE_PATH,
    RESULTS_PATH,
    SHUFFLE_PARTITIONS,
    PREVIEW_ROWS,
)

# ─────────────────────────────────────────────────────────────
# SECTION 1: DERIVED PATHS
# ─────────────────────────────────────────────────────────────

GOLD_PATH = f"{WAREHOUSE_PATH}/gold"


# ─────────────────────────────────────────────────────────────
# SECTION 2: SPARK SESSION
# ─────────────────────────────────────────────────────────────

def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommercePipelineAnalytics")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────
# SECTION 3: REGISTER GOLD TABLES AS TEMP VIEWS
#
# Spark SQL queries reference tables by name, not by path.
# createOrReplaceTempView() registers each Gold Parquet dataset
# as a named table visible within this Spark session.
# All 9 Gold tables are registered before any query runs.
# ─────────────────────────────────────────────────────────────

def register_gold_tables(spark):
    print("[INFO] Registering Gold tables as Spark SQL views...")

    tables = [
        "fact_orders",
        "fact_order_items",
        "fact_payments",
        "fact_reviews",
        "dim_customers",
        "dim_products",
        "dim_sellers",
        "dim_payment_method",
        "dim_time",
    ]

    for table in tables:
        (
            spark.read
            .parquet(f"{GOLD_PATH}/{table}")
            .createOrReplaceTempView(table)
        )
        print(f"  Registered: {table}")

    print("[INFO] All tables registered.\n")


# ─────────────────────────────────────────────────────────────
# SECTION 4: QUERY RUNNER HELPER
#
# Every query goes through this function which:
#   A. Prints the result to terminal (show)
#   B. Saves the full result to Parquet (write)
#
# This keeps the query functions clean — they only contain SQL.
# ─────────────────────────────────────────────────────────────

def run_query(spark, query_name, sql):
    print("=" * 60)
    print(f"  {query_name}")
    print("=" * 60)

    result = spark.sql(sql)

    # Option A: print preview to terminal
    result.show(PREVIEW_ROWS, truncate=False)

    # Option B: write full result to Parquet
    out_path = f"{RESULTS_PATH}/{query_name.lower().replace(' ', '_').replace(':', '')}"
    (
        result
        .coalesce(1)           # one file per result — these are small summary tables
        .write
        .mode("overwrite")
        .parquet(out_path)
    )
    print(f"  Full result saved → {out_path}\n")

    return result


# ─────────────────────────────────────────────────────────────
# SECTION 5: QUERY GROUP 1 — REVENUE ANALYTICS
# Business question: Where is money coming from?
# ─────────────────────────────────────────────────────────────

def q1a_revenue_by_category(spark):
    return run_query(spark, "Q1a: Revenue by Product Category", """
        SELECT
            p.product_category,
            COUNT(oi.order_id)              AS total_items_sold,
            COUNT(DISTINCT oi.order_id)     AS total_orders,
            ROUND(SUM(oi.price), 2)         AS total_revenue_brl,
            ROUND(AVG(oi.price), 2)         AS avg_item_price,
            ROUND(SUM(oi.freight_value), 2) AS total_freight_brl
        FROM fact_order_items oi
        JOIN dim_products p ON oi.product_id = p.product_id
        WHERE p.product_category IS NOT NULL
        GROUP BY p.product_category
        ORDER BY total_revenue_brl DESC
    """)


def q1b_monthly_revenue_trend(spark):
    # First register a monthly revenue CTE as a temp view
    # so we can apply the window function over it
    spark.sql("""
        SELECT
            t.year,
            t.month,
            ROUND(SUM(fp.payment_value), 2) AS monthly_revenue
        FROM fact_payments fp
        JOIN fact_orders fo ON fp.order_id = fo.order_id
        JOIN dim_time t     ON DATE(fo.order_purchase_timestamp) = t.event_date
        GROUP BY t.year, t.month
        ORDER BY t.year, t.month
    """).createOrReplaceTempView("monthly_revenue_base")

    return run_query(spark, "Q1b: Monthly Revenue Trend with 3-Month Moving Average", """
        SELECT
            year,
            month,
            monthly_revenue,
            ROUND(
                AVG(monthly_revenue) OVER (
                    ORDER BY year, month
                    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
                ), 2
            ) AS moving_avg_3_months,
            ROUND(
                monthly_revenue - LAG(monthly_revenue, 1) OVER (ORDER BY year, month),
                2
            ) AS mom_change_brl
        FROM monthly_revenue_base
        ORDER BY year, month
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 6: QUERY GROUP 2 — SELLER PERFORMANCE
# Business question: Who are our best and worst sellers?
# ─────────────────────────────────────────────────────────────

def q2a_seller_quality_ranking(spark):
    return run_query(spark, "Q2a: Seller Quality Ranking by Review Score", """
        SELECT
            s.seller_id,
            s.seller_city,
            s.seller_state,
            COUNT(fr.review_id)             AS total_reviews,
            ROUND(AVG(fr.review_score), 3)  AS avg_review_score,
            SUM(CASE WHEN fr.review_score >= 4 THEN 1 ELSE 0 END) AS positive_reviews,
            SUM(CASE WHEN fr.review_score <= 2 THEN 1 ELSE 0 END) AS negative_reviews,
            ROUND(SUM(oi.price), 2)         AS total_revenue_brl,
            RANK() OVER (
                ORDER BY AVG(fr.review_score) DESC
            )                               AS quality_rank
        FROM dim_sellers s
        JOIN fact_order_items oi ON s.seller_id  = oi.seller_id
        JOIN fact_orders fo      ON oi.order_id  = fo.order_id
        JOIN fact_reviews fr     ON fo.order_id  = fr.order_id
        GROUP BY s.seller_id, s.seller_city, s.seller_state
        HAVING COUNT(fr.review_id) >= 10
        ORDER BY avg_review_score DESC
    """)


def q2b_seller_delivery_performance(spark):
    return run_query(spark, "Q2b: Seller Delivery Performance", """
        SELECT
            s.seller_state,
            COUNT(fo.order_id)                          AS total_orders,
            ROUND(AVG(
                DATEDIFF(
                    fo.order_delivered_customer_date,
                    fo.order_purchase_timestamp
                )
            ), 1)                                       AS avg_actual_delivery_days,
            ROUND(AVG(
                DATEDIFF(
                    fo.order_estimated_delivery_date,
                    fo.order_purchase_timestamp
                )
            ), 1)                                       AS avg_estimated_delivery_days,
            ROUND(AVG(
                DATEDIFF(
                    fo.order_estimated_delivery_date,
                    fo.order_delivered_customer_date
                )
            ), 1)                                       AS avg_days_early_positive,
            SUM(CASE
                WHEN fo.order_delivered_customer_date <= fo.order_estimated_delivery_date
                THEN 1 ELSE 0
            END) * 100.0 / COUNT(fo.order_id)          AS pct_on_time
        FROM dim_sellers s
        JOIN fact_order_items oi ON s.seller_id = oi.seller_id
        JOIN fact_orders fo      ON oi.order_id = fo.order_id
        WHERE fo.order_status = 'delivered'
          AND fo.order_delivered_customer_date IS NOT NULL
          AND fo.order_estimated_delivery_date IS NOT NULL
        GROUP BY s.seller_state
        ORDER BY avg_actual_delivery_days ASC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 7: QUERY GROUP 3 — FREIGHT EFFICIENCY
# Business question: Are we pricing shipping correctly?
# ─────────────────────────────────────────────────────────────

def q3a_freight_efficiency_by_category(spark):
    return run_query(spark, "Q3a: Category-Level Freight Efficiency (Freight per kg)", """
        SELECT
            p.product_category,
            COUNT(*)                                                AS total_items,
            ROUND(AVG(p.product_weight_g), 0)                      AS avg_weight_g,
            ROUND(AVG(oi.freight_value), 2)                        AS avg_freight_brl,
            ROUND(
                AVG(oi.freight_value / NULLIF(p.product_weight_g, 0)) * 1000,
                4
            )                                                       AS avg_freight_per_kg,
            RANK() OVER (
                ORDER BY AVG(oi.freight_value / NULLIF(p.product_weight_g, 0)) DESC
            )                                                       AS cost_rank
        FROM fact_order_items oi
        JOIN dim_products p ON oi.product_id = p.product_id
        WHERE p.product_weight_g > 0
          AND p.product_category IS NOT NULL
        GROUP BY p.product_category
        HAVING COUNT(*) > 50
        ORDER BY avg_freight_per_kg DESC
    """)


def q3b_weight_vs_freight_buckets(spark):
    return run_query(spark, "Q3b: Product Weight vs Freight Cost by Weight Bucket", """
        SELECT
            CASE
                WHEN p.product_weight_g <= 500              THEN '0-500g'
                WHEN p.product_weight_g <= 1000             THEN '500g-1kg'
                WHEN p.product_weight_g <= 5000             THEN '1kg-5kg'
                WHEN p.product_weight_g <= 10000            THEN '5kg-10kg'
                ELSE '10kg+'
            END                                             AS weight_bucket,
            COUNT(*)                                        AS total_items,
            ROUND(AVG(p.product_weight_g), 0)              AS avg_weight_g,
            ROUND(AVG(oi.freight_value), 2)                AS avg_freight_brl,
            ROUND(MIN(oi.freight_value), 2)                AS min_freight_brl,
            ROUND(MAX(oi.freight_value), 2)                AS max_freight_brl,
            ROUND(PERCENTILE_APPROX(oi.freight_value, 0.5), 2) AS median_freight_brl
        FROM fact_order_items oi
        JOIN dim_products p ON oi.product_id = p.product_id
        WHERE p.product_weight_g IS NOT NULL
          AND p.product_weight_g > 0
        GROUP BY
            CASE
                WHEN p.product_weight_g <= 500   THEN '0-500g'
                WHEN p.product_weight_g <= 1000  THEN '500g-1kg'
                WHEN p.product_weight_g <= 5000  THEN '1kg-5kg'
                WHEN p.product_weight_g <= 10000 THEN '5kg-10kg'
                ELSE '10kg+'
            END
        ORDER BY avg_weight_g ASC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 8: QUERY GROUP 4 — CUSTOMER ANALYTICS
# Business question: Who are our best customers?
# ─────────────────────────────────────────────────────────────

def q4a_customer_lifetime_value(spark):
    return run_query(spark, "Q4a: Customer Lifetime Value (CLV)", """
        SELECT
            c.customer_unique_id,
            c.customer_state,
            COUNT(DISTINCT fo.order_id)     AS total_orders,
            ROUND(SUM(oi.price), 2)         AS total_spend_brl,
            ROUND(AVG(oi.price), 2)         AS avg_item_price,
            ROUND(SUM(oi.price) /
                NULLIF(COUNT(DISTINCT fo.order_id), 0), 2) AS avg_order_value,
            RANK() OVER (
                ORDER BY SUM(oi.price) DESC
            )                               AS clv_rank
        FROM dim_customers c
        JOIN fact_orders fo      ON c.customer_id      = fo.customer_id
        JOIN fact_order_items oi ON fo.order_id        = oi.order_id
        GROUP BY c.customer_unique_id, c.customer_state
        ORDER BY total_spend_brl DESC
        LIMIT 100
    """)


def q4b_rfm_segmentation(spark):
    # Step 1: compute raw RFM values
    spark.sql("""
        SELECT
            c.customer_unique_id,
            DATEDIFF(
                MAX(fo.order_purchase_timestamp),
                MAX(fo.order_purchase_timestamp) OVER ()
            ) * -1                                          AS recency_days,
            COUNT(DISTINCT fo.order_id)                    AS frequency,
            ROUND(SUM(fp.payment_value), 2)                AS monetary_brl
        FROM dim_customers c
        JOIN fact_orders fo   ON c.customer_id = fo.customer_id
        JOIN fact_payments fp ON fo.order_id   = fp.order_id
        GROUP BY c.customer_unique_id
    """).createOrReplaceTempView("rfm_raw")

    # Step 2: score into quartiles (4=best, 1=worst)
    spark.sql("""
        SELECT
            customer_unique_id,
            recency_days,
            frequency,
            monetary_brl,
            NTILE(4) OVER (ORDER BY recency_days ASC)   AS r_score,
            NTILE(4) OVER (ORDER BY frequency DESC)      AS f_score,
            NTILE(4) OVER (ORDER BY monetary_brl DESC)   AS m_score
        FROM rfm_raw
    """).createOrReplaceTempView("rfm_scored")

    # Step 3: label segments
    return run_query(spark, "Q4b: RFM Customer Segmentation", """
        SELECT
            customer_unique_id,
            recency_days,
            frequency,
            monetary_brl,
            r_score,
            f_score,
            m_score,
            (r_score + f_score + m_score)   AS rfm_total,
            CASE
                WHEN r_score = 4 AND f_score = 4 AND m_score = 4 THEN 'Champions'
                WHEN r_score >= 3 AND f_score >= 3               THEN 'Loyal Customers'
                WHEN r_score = 4 AND f_score <= 2                THEN 'Recent Customers'
                WHEN r_score >= 3 AND m_score >= 3               THEN 'Potential Loyalists'
                WHEN r_score = 1 AND f_score >= 3                THEN 'At Risk'
                WHEN r_score = 1 AND f_score = 1                 THEN 'Lost'
                ELSE 'Needs Attention'
            END                             AS rfm_segment
        FROM rfm_scored
        ORDER BY rfm_total DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 9: QUERY GROUP 5 — REVIEW ANALYTICS
# Business question: Are customers satisfied and with what?
# ─────────────────────────────────────────────────────────────

def q5a_review_score_by_category(spark):
    return run_query(spark, "Q5a: Average Review Score by Product Category", """
        SELECT
            p.product_category,
            COUNT(fr.review_id)                         AS total_reviews,
            ROUND(AVG(fr.review_score), 3)              AS avg_score,
            SUM(CASE WHEN fr.review_score = 5 THEN 1 ELSE 0 END) AS five_star,
            SUM(CASE WHEN fr.review_score = 1 THEN 1 ELSE 0 END) AS one_star,
            ROUND(
                SUM(CASE WHEN fr.review_score >= 4 THEN 1 ELSE 0 END) * 100.0
                / COUNT(fr.review_id), 1
            )                                           AS pct_positive
        FROM fact_reviews fr
        JOIN fact_orders fo      ON fr.order_id  = fo.order_id
        JOIN fact_order_items oi ON fo.order_id  = oi.order_id
        JOIN dim_products p      ON oi.product_id = p.product_id
        WHERE p.product_category IS NOT NULL
        GROUP BY p.product_category
        HAVING COUNT(fr.review_id) >= 50
        ORDER BY avg_score DESC
    """)


def q5b_satisfaction_trend(spark):
    return run_query(spark, "Q5b: Customer Satisfaction Trend by Month", """
        SELECT
            t.year,
            t.month,
            COUNT(fr.review_id)                     AS total_reviews,
            ROUND(AVG(fr.review_score), 3)          AS avg_score,
            ROUND(
                AVG(fr.review_score) - LAG(AVG(fr.review_score), 1) OVER (
                    ORDER BY t.year, t.month
                ), 3
            )                                       AS mom_score_change
        FROM fact_reviews fr
        JOIN dim_time t ON DATE(fr.review_creation_date) = t.event_date
        GROUP BY t.year, t.month
        ORDER BY t.year, t.month
    """)


def q5c_review_response_time(spark):
    return run_query(spark, "Q5c: Review Response Time Analysis", """
        SELECT
            review_score,
            COUNT(*)                                                AS total_reviews,
            ROUND(AVG(
                DATEDIFF(review_answer_timestamp, review_creation_date)
            ), 1)                                                   AS avg_response_days,
            MIN(
                DATEDIFF(review_answer_timestamp, review_creation_date)
            )                                                       AS min_response_days,
            MAX(
                DATEDIFF(review_answer_timestamp, review_creation_date)
            )                                                       AS max_response_days,
            ROUND(PERCENTILE_APPROX(
                DATEDIFF(review_answer_timestamp, review_creation_date), 0.95
            ), 1)                                                   AS p95_response_days
        FROM fact_reviews
        WHERE review_answer_timestamp IS NOT NULL
          AND review_creation_date    IS NOT NULL
        GROUP BY review_score
        ORDER BY review_score DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 10: QUERY GROUP 6 — PAYMENT ANALYTICS
# Business question: How do customers prefer to pay?
# ─────────────────────────────────────────────────────────────

def q6a_payment_method_breakdown(spark):
    return run_query(spark, "Q6a: Payment Method Breakdown", """
        SELECT
            payment_type,
            COUNT(DISTINCT order_id)                AS total_orders,
            COUNT(*)                                AS total_transactions,
            ROUND(SUM(payment_value), 2)            AS total_revenue_brl,
            ROUND(AVG(payment_value), 2)            AS avg_payment_value,
            ROUND(
                SUM(payment_value) * 100.0
                / SUM(SUM(payment_value)) OVER (), 2
            )                                       AS pct_of_total_revenue
        FROM fact_payments
        WHERE payment_type != 'unknown'
        GROUP BY payment_type
        ORDER BY total_revenue_brl DESC
    """)


def q6b_installment_patterns(spark):
    return run_query(spark, "Q6b: Installment Usage by Product Category", """
        SELECT
            p.product_category,
            COUNT(DISTINCT fo.order_id)             AS total_orders,
            ROUND(AVG(fp.payment_installments), 2)  AS avg_installments,
            MAX(fp.payment_installments)            AS max_installments,
            ROUND(AVG(fp.payment_value), 2)         AS avg_order_value_brl,
            SUM(CASE WHEN fp.payment_installments > 1
                THEN 1 ELSE 0 END) * 100.0
                / COUNT(*)                          AS pct_using_installments
        FROM fact_payments fp
        JOIN fact_orders fo      ON fp.order_id   = fo.order_id
        JOIN fact_order_items oi ON fo.order_id   = oi.order_id
        JOIN dim_products p      ON oi.product_id = p.product_id
        WHERE fp.payment_type = 'credit_card'
          AND p.product_category IS NOT NULL
        GROUP BY p.product_category
        HAVING COUNT(DISTINCT fo.order_id) >= 30
        ORDER BY avg_installments DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 11: QUERY GROUP 7 — GEOGRAPHIC ANALYTICS
# Business question: Where are our customers and sellers?
# ─────────────────────────────────────────────────────────────

def q7a_revenue_by_state(spark):
    return run_query(spark, "Q7a: Revenue by Customer State", """
        SELECT
            c.customer_state,
            COUNT(DISTINCT fo.order_id)     AS total_orders,
            COUNT(DISTINCT c.customer_unique_id) AS unique_customers,
            ROUND(SUM(oi.price), 2)         AS total_revenue_brl,
            ROUND(AVG(oi.price), 2)         AS avg_item_price,
            ROUND(SUM(oi.freight_value), 2) AS total_freight_brl,
            RANK() OVER (
                ORDER BY SUM(oi.price) DESC
            )                               AS revenue_rank
        FROM dim_customers c
        JOIN fact_orders fo      ON c.customer_id  = fo.customer_id
        JOIN fact_order_items oi ON fo.order_id    = oi.order_id
        GROUP BY c.customer_state
        ORDER BY total_revenue_brl DESC
    """)


def q7b_freight_vs_distance(spark):
    return run_query(spark, "Q7b: Freight Cost vs Seller-Customer Distance", """
        SELECT
            p.product_category,
            ROUND(AVG(
                2 * 6371 * ASIN(SQRT(
                    POWER(SIN((s.seller_lat - c.lat) * 3.14159265 / 360), 2) +
                    COS(c.lat * 3.14159265 / 180) *
                    COS(s.seller_lat * 3.14159265 / 180) *
                    POWER(SIN((s.seller_lng - c.lng) * 3.14159265 / 360), 2)
                ))
            ), 1)                           AS avg_distance_km,
            ROUND(AVG(oi.freight_value), 2) AS avg_freight_brl,
            COUNT(*)                        AS total_items
        FROM fact_order_items oi
        JOIN fact_orders fo  ON oi.order_id   = fo.order_id
        JOIN dim_customers c ON fo.customer_id = c.customer_id
        JOIN dim_sellers s   ON oi.seller_id   = s.seller_id
        JOIN dim_products p  ON oi.product_id  = p.product_id
        WHERE c.lat IS NOT NULL
          AND c.lng IS NOT NULL
          AND s.seller_lat IS NOT NULL
          AND s.seller_lng IS NOT NULL
          AND p.product_category IS NOT NULL
        GROUP BY p.product_category
        HAVING COUNT(*) >= 50
        ORDER BY avg_distance_km DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 12: QUERY GROUP 8 — ORDER STATUS & DELIVERY
# Business question: How healthy is our fulfillment pipeline?
# ─────────────────────────────────────────────────────────────

def q8a_order_status_breakdown(spark):
    return run_query(spark, "Q8a: Order Status Breakdown", """
        SELECT
            order_status,
            COUNT(*)                                    AS total_orders,
            ROUND(
                COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2
            )                                           AS pct_of_total
        FROM fact_orders
        GROUP BY order_status
        ORDER BY total_orders DESC
    """)


def q8b_delivery_ontime_rate(spark):
    return run_query(spark, "Q8b: On-Time Delivery Rate by Seller State", """
        SELECT
            s.seller_state,
            COUNT(fo.order_id)                          AS delivered_orders,
            SUM(CASE
                WHEN fo.order_delivered_customer_date <= fo.order_estimated_delivery_date
                THEN 1 ELSE 0 END)                      AS on_time_count,
            ROUND(
                SUM(CASE
                    WHEN fo.order_delivered_customer_date <= fo.order_estimated_delivery_date
                    THEN 1 ELSE 0 END) * 100.0
                / COUNT(fo.order_id), 2
            )                                           AS pct_on_time,
            ROUND(AVG(
                DATEDIFF(
                    fo.order_delivered_customer_date,
                    fo.order_purchase_timestamp
                )
            ), 1)                                       AS avg_delivery_days
        FROM fact_orders fo
        JOIN fact_order_items oi ON fo.order_id  = oi.order_id
        JOIN dim_sellers s       ON oi.seller_id = s.seller_id
        WHERE fo.order_status = 'delivered'
          AND fo.order_delivered_customer_date IS NOT NULL
          AND fo.order_estimated_delivery_date IS NOT NULL
        GROUP BY s.seller_state
        HAVING COUNT(fo.order_id) >= 20
        ORDER BY pct_on_time DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 13: QUERY GROUP 9 — TOP PRODUCTS
# Business question: What sells most and earns most?
# ─────────────────────────────────────────────────────────────

def q9a_top_products_by_revenue(spark):
    return run_query(spark, "Q9a: Top 20 Products by Revenue", """
        SELECT
            oi.product_id,
            p.product_category,
            COUNT(*)                        AS times_sold,
            ROUND(SUM(oi.price), 2)         AS total_revenue_brl,
            ROUND(AVG(oi.price), 2)         AS avg_price,
            RANK() OVER (
                ORDER BY SUM(oi.price) DESC
            )                               AS revenue_rank
        FROM fact_order_items oi
        JOIN dim_products p ON oi.product_id = p.product_id
        GROUP BY oi.product_id, p.product_category
        ORDER BY total_revenue_brl DESC
        LIMIT 20
    """)


def q9b_top_products_per_category(spark):
    return run_query(spark, "Q9b: Top 3 Products by Revenue Within Each Category", """
        SELECT *
        FROM (
            SELECT
                p.product_category,
                oi.product_id,
                COUNT(*)                    AS times_sold,
                ROUND(SUM(oi.price), 2)     AS total_revenue_brl,
                RANK() OVER (
                    PARTITION BY p.product_category
                    ORDER BY SUM(oi.price) DESC
                )                           AS rank_in_category
            FROM fact_order_items oi
            JOIN dim_products p ON oi.product_id = p.product_id
            WHERE p.product_category IS NOT NULL
            GROUP BY p.product_category, oi.product_id
        )
        WHERE rank_in_category <= 3
        ORDER BY product_category, rank_in_category
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 14: QUERY GROUP 10 — COHORT & RETENTION
# Business question: Do customers come back?
# ─────────────────────────────────────────────────────────────

def q10a_cohort_retention(spark):
    # Step 1: assign each unique customer their cohort month
    spark.sql("""
        SELECT
            c.customer_unique_id,
            DATE_FORMAT(MIN(fo.order_purchase_timestamp), 'yyyy-MM') AS cohort_month,
            DATE_FORMAT(fo.order_purchase_timestamp, 'yyyy-MM')       AS order_month
        FROM dim_customers c
        JOIN fact_orders fo ON c.customer_id = fo.customer_id
        GROUP BY c.customer_unique_id, DATE_FORMAT(fo.order_purchase_timestamp, 'yyyy-MM')
    """).createOrReplaceTempView("customer_cohorts")

    return run_query(spark, "Q10a: Monthly Cohort Retention", """
        SELECT
            cohort_month,
            order_month,
            COUNT(DISTINCT customer_unique_id)  AS active_customers,
            FIRST(COUNT(DISTINCT customer_unique_id)) OVER (
                PARTITION BY cohort_month
                ORDER BY order_month
            )                                   AS cohort_size,
            ROUND(
                COUNT(DISTINCT customer_unique_id) * 100.0 /
                FIRST(COUNT(DISTINCT customer_unique_id)) OVER (
                    PARTITION BY cohort_month ORDER BY order_month
                ), 2
            )                                   AS retention_pct
        FROM customer_cohorts
        GROUP BY cohort_month, order_month
        ORDER BY cohort_month, order_month
    """)


def q10b_repeat_vs_onetimebuyers(spark):
    spark.sql("""
        SELECT
            c.customer_unique_id,
            COUNT(DISTINCT fo.order_id)     AS order_count,
            ROUND(SUM(fp.payment_value), 2) AS total_spend_brl
        FROM dim_customers c
        JOIN fact_orders fo   ON c.customer_id = fo.customer_id
        JOIN fact_payments fp ON fo.order_id   = fp.order_id
        GROUP BY c.customer_unique_id
    """).createOrReplaceTempView("customer_orders")

    return run_query(spark, "Q10b: Repeat vs One-Time Buyers", """
        SELECT
            CASE WHEN order_count = 1 THEN 'One-Time Buyer'
                 ELSE 'Repeat Buyer'
            END                                     AS buyer_type,
            COUNT(*)                                AS customer_count,
            ROUND(SUM(total_spend_brl), 2)          AS total_revenue_brl,
            ROUND(AVG(total_spend_brl), 2)          AS avg_spend_per_customer,
            ROUND(
                SUM(total_spend_brl) * 100.0
                / SUM(SUM(total_spend_brl)) OVER (), 2
            )                                       AS pct_of_total_revenue
        FROM customer_orders
        GROUP BY
            CASE WHEN order_count = 1 THEN 'One-Time Buyer'
                 ELSE 'Repeat Buyer'
            END
        ORDER BY total_revenue_brl DESC
    """)


# ─────────────────────────────────────────────────────────────
# SECTION 15: MAIN — RUN ALL QUERIES
# ─────────────────────────────────────────────────────────────

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("  E-Commerce Pipeline — Business Analytics")
    print("=" * 60)

    # Register all Gold tables as SQL views
    register_gold_tables(spark)

    # ── Group 1: Revenue ──────────────────────────────────────
    q1a_revenue_by_category(spark)
    q1b_monthly_revenue_trend(spark)

    # ── Group 2: Seller Performance ───────────────────────────
    q2a_seller_quality_ranking(spark)
    q2b_seller_delivery_performance(spark)

    # ── Group 3: Freight Efficiency ───────────────────────────
    q3a_freight_efficiency_by_category(spark)
    q3b_weight_vs_freight_buckets(spark)

    # ── Group 4: Customer Analytics ───────────────────────────
    q4a_customer_lifetime_value(spark)
    q4b_rfm_segmentation(spark)

    # ── Group 5: Review Analytics ─────────────────────────────
    q5a_review_score_by_category(spark)
    q5b_satisfaction_trend(spark)
    q5c_review_response_time(spark)

    # ── Group 6: Payment Analytics ────────────────────────────
    q6a_payment_method_breakdown(spark)
    q6b_installment_patterns(spark)

    # ── Group 7: Geographic Analytics ────────────────────────
    q7a_revenue_by_state(spark)
    q7b_freight_vs_distance(spark)

    # ── Group 8: Order Status & Delivery ─────────────────────
    q8a_order_status_breakdown(spark)
    q8b_delivery_ontime_rate(spark)

    # ── Group 9: Top Products ─────────────────────────────────
    q9a_top_products_by_revenue(spark)
    q9b_top_products_per_category(spark)

    # ── Group 10: Cohort & Retention ──────────────────────────
    q10a_cohort_retention(spark)
    q10b_repeat_vs_onetimebuyers(spark)

    print("=" * 60)
    print("  All queries complete.")
    print(f"  Results saved → {RESULTS_PATH}/")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
