"""
producer/event_generator.py

Entry point of the entire pipeline. This script:
  1. Creates all 5 Kafka topics via KafkaAdminClient (if they don't exist)
  2. Loads and joins the relevant Olist CSV files
  3. Synthesizes cart event timestamps from order purchase timestamps
  4. Replays all events in chronological order to their respective Kafka topics

Topics produced:
  order_events   (3 partitions, keyed by order_id)
  cart_events    (3 partitions, keyed by order_id)
  payment_events (3 partitions, keyed by order_id)
  user_events    (2 partitions, keyed by customer_id)
  review_events  (2 partitions, keyed by order_id)

Dependencies:
  pip install kafka-python pandas
  docker-compose up -d  (Kafka must be running on localhost:9092)
"""

import json
import time
import logging
import pandas as pd
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config.settings import (
    KAFKA_BROKER_EXTERNAL as KAFKA_BROKER,
    DATA_DIR,
    TOPICS,
    REPLAY_DELAY,
    CART_ITEM_INTERVAL_MINUTES,
    LOG_EVERY_N,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# SECTION 1: CSV FILE PATHS
# All other config lives in config/settings.py.
# ─────────────────────────────────────────────────────────────

ORDERS_CSV    = f"{DATA_DIR}/olist_orders_dataset.csv"
ITEMS_CSV     = f"{DATA_DIR}/olist_order_items_dataset.csv"
PAYMENTS_CSV  = f"{DATA_DIR}/olist_order_payments_dataset.csv"
CUSTOMERS_CSV = f"{DATA_DIR}/olist_customers_dataset.csv"
REVIEWS_CSV   = f"{DATA_DIR}/olist_order_reviews_dataset.csv"


# ─────────────────────────────────────────────────────────────
# SECTION 2: TOPIC SETUP via KafkaAdminClient
#
# Creates all 5 topics programmatically before any messages are
# sent. If a topic already exists (e.g. producer is restarted),
# the error is caught and skipped — no crash, no duplicates.
#
# replication_factor=1 because we run a single Kafka broker
# locally. In production (3+ brokers) this would be 3.
# ─────────────────────────────────────────────────────────────

def setup_topics():
    log.info("Connecting to Kafka broker at %s to set up topics...", KAFKA_BROKER)
    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_BROKER,
        client_id="ecommerce-pipeline-admin"
    )

    new_topics = [
        NewTopic(
            name=topic_name,
            num_partitions=partitions,
            replication_factor=1
        )
        for topic_name, (partitions, _) in TOPICS.items()
    ]

    created = []
    skipped = []

    for topic in new_topics:
        try:
            admin.create_topics([topic])
            created.append(topic.name)
        except TopicAlreadyExistsError:
            skipped.append(topic.name)

    if created:
        log.info("Created topics: %s", created)
    if skipped:
        log.info("Topics already exist (skipped): %s", skipped)

    admin.close()


# ─────────────────────────────────────────────────────────────
# SECTION 3: LOAD AND PREPARE DATA
#
# Reads the Olist CSVs and builds 5 event DataFrames — one per
# Kafka topic. Each DataFrame has two extra columns injected:
#   _topic     → which Kafka topic this event belongs to
#   _key       → the partition key (order_id or customer_id)
#   _timestamp → the event timestamp used for chronological sort
#
# cart_events timestamps are synthesized by counting back from
# order_purchase_timestamp by CART_ITEM_INTERVAL_MINUTES per
# item, so the replay sequence is:
#   item added → item added → ... → order placed → payment
# ─────────────────────────────────────────────────────────────

def load_data():
    log.info("Loading CSV files...")

    orders    = pd.read_csv(ORDERS_CSV,    parse_dates=["order_purchase_timestamp",
                                                         "order_approved_at",
                                                         "order_delivered_customer_date",
                                                         "order_estimated_delivery_date"])
    items     = pd.read_csv(ITEMS_CSV)
    payments  = pd.read_csv(PAYMENTS_CSV)
    customers = pd.read_csv(CUSTOMERS_CSV)
    reviews   = pd.read_csv(REVIEWS_CSV,   parse_dates=["review_creation_date",
                                                          "review_answer_timestamp"])

    log.info("Loaded: %d orders, %d items, %d payments, %d customers, %d reviews",
             len(orders), len(items), len(payments), len(customers), len(reviews))

    # ── order_events ──────────────────────────────────────────
    # Each row = one order lifecycle event.
    # Timestamp = order_purchase_timestamp (when customer checked out).
    # Nulls in delivery columns are expected for undelivered orders
    # — we fill them with empty string so JSON serialization is clean.
    log.info("Preparing order_events...")
    order_events = orders.copy()
    order_events["_topic"]     = "order_events"
    order_events["_key"]       = order_events["order_id"]
    order_events["_timestamp"] = order_events["order_purchase_timestamp"]

    # Convert timestamps to ISO strings for JSON serialization
    for col in ["order_purchase_timestamp", "order_approved_at",
                "order_delivered_customer_date", "order_estimated_delivery_date"]:
        order_events[col] = order_events[col].astype(str).replace("NaT", "")

    # ── cart_events ───────────────────────────────────────────
    # Each row = one item added to a cart.
    # Source: order_items joined with orders to get:
    #   - customer_id (not in order_items directly)
    #   - order_purchase_timestamp (to synthesize add-to-cart time)
    #
    # Timestamp synthesis:
    #   For each order, count total items (n).
    #   item at position i gets timestamp:
    #     purchase_time - ((n - i) * CART_ITEM_INTERVAL_MINUTES) minutes
    #   This means the last item was added 5 min before purchase,
    #   second-to-last 10 min before, etc.
    log.info("Preparing cart_events (joining items + orders)...")
    cart = items.merge(
        orders[["order_id", "customer_id", "order_purchase_timestamp"]],
        on="order_id",
        how="left"
    )

    # Count items per order to compute offsets
    cart["_n_items"] = cart.groupby("order_id")["order_item_id"].transform("max").astype(int)
    cart["order_item_id"] = cart["order_item_id"].astype(int)

    # Synthesize timestamp: purchase_time - ((n_items - item_position) * interval)
    cart["_timestamp"] = (
        cart["order_purchase_timestamp"]
        - pd.to_timedelta(
            (cart["_n_items"] - cart["order_item_id"]) * CART_ITEM_INTERVAL_MINUTES,
            unit="min"
        )
    )

    cart["_topic"] = "cart_events"
    cart["_key"]   = cart["order_id"]
    cart["event_type"] = "cart_add"

    # Convert purchase timestamp to string for JSON
    cart["order_purchase_timestamp"] = cart["order_purchase_timestamp"].astype(str)
    cart = cart.drop(columns=["_n_items"])

    # ── payment_events ────────────────────────────────────────
    # Each row = one payment record for an order.
    # Some orders have multiple payment rows (payment_sequential > 1)
    # because customers split payments across methods (e.g. voucher + credit card).
    # Timestamp borrowed from orders via order_id join.
    log.info("Preparing payment_events...")
    payment_events = payments.merge(
        orders[["order_id", "order_purchase_timestamp"]],
        on="order_id",
        how="left"
    )
    payment_events["_topic"]     = "payment_events"
    payment_events["_key"]       = payment_events["order_id"]
    payment_events["_timestamp"] = payment_events["order_purchase_timestamp"]
    payment_events["order_purchase_timestamp"] = payment_events["order_purchase_timestamp"].astype(str)

    # ── user_events ───────────────────────────────────────────
    # Each row = one customer profile event (customer registered / first seen).
    # Timestamp borrowed from their first order's purchase timestamp.
    # customer_id in olist_orders is a per-order ID (not unique per person).
    # customer_unique_id is the true unique customer identifier.
    log.info("Preparing user_events...")

    # Get each customer's earliest order timestamp (first time we saw them)
    first_order = orders.groupby("customer_id")["order_purchase_timestamp"].min().reset_index()
    first_order.columns = ["customer_id", "first_order_timestamp"]

    user_events = customers.merge(first_order, on="customer_id", how="left")
    user_events["_topic"]     = "user_events"
    user_events["_key"]       = user_events["customer_id"]
    user_events["_timestamp"] = user_events["first_order_timestamp"]
    user_events["first_order_timestamp"] = user_events["first_order_timestamp"].astype(str)

    # ── review_events ─────────────────────────────────────────
    # Each row = one customer review submitted after delivery.
    # Timestamp = review_creation_date (when customer wrote the review).
    # This is always AFTER the order was delivered, so reviews will
    # naturally appear later in the chronological replay — which is correct.
    log.info("Preparing review_events...")
    review_events = reviews.copy()
    review_events["_topic"]     = "review_events"
    review_events["_key"]       = review_events["order_id"]
    review_events["_timestamp"] = review_events["review_creation_date"]

    for col in ["review_creation_date", "review_answer_timestamp"]:
        review_events[col] = review_events[col].astype(str).replace("NaT", "")

    # Fill missing comment fields with empty string
    review_events["review_comment_title"]   = review_events["review_comment_title"].fillna("")
    review_events["review_comment_message"] = review_events["review_comment_message"].fillna("")

    return order_events, cart, payment_events, user_events, review_events


# ─────────────────────────────────────────────────────────────
# SECTION 4: REPLAY PRODUCER
#
# Merges all 5 event DataFrames into one master list sorted by
# _timestamp. Iterates through it and publishes each event as a
# JSON message to the correct Kafka topic with the correct key.
#
# Internal columns (_topic, _key, _timestamp) are stripped
# before serializing to JSON — they are routing metadata, not
# business data.
#
# REPLAY_DELAY controls speed:
#   0.01s → ~100 events/sec → full dataset in ~70 minutes
#   0.0s  → as fast as possible → full dataset in ~30 seconds
# ─────────────────────────────────────────────────────────────

def produce_events(order_events, cart, payment_events, user_events, review_events):
    log.info("Merging and sorting all events by timestamp...")

    all_events = pd.concat(
        [order_events, cart, payment_events, user_events, review_events],
        ignore_index=True,
        sort=False
    )

    # Drop rows where timestamp is null (unmatched joins — very rare)
    before = len(all_events)
    all_events = all_events.dropna(subset=["_timestamp"])
    dropped = before - len(all_events)
    if dropped > 0:
        log.warning("Dropped %d rows with null timestamps", dropped)

    # Sort chronologically — this is the replay order
    all_events = all_events.sort_values("_timestamp").reset_index(drop=True)
    total = len(all_events)
    log.info("Total events to publish: %d", total)

    # Internal routing columns — strip before publishing
    meta_cols = {"_topic", "_key", "_timestamp"}

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        # Retry up to 3 times on transient failures
        retries=3,
        # Wait for leader acknowledgment before considering message sent
        acks="all",
        # Batch messages to reduce network overhead
        batch_size=16384,
        linger_ms=5,
    )

    log.info("Starting replay at %.3f second delay between events...", REPLAY_DELAY)

    for i, row in all_events.iterrows():
        topic = row["_topic"]
        key   = str(row["_key"])

        # Build the event payload — only business columns, no metadata
        payload = {
            col: (None if pd.isna(val) else val)
            for col, val in row.items()
            if col not in meta_cols
        }

        producer.send(
            topic=topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload, default=str).encode("utf-8")
        )

        if (i + 1) % LOG_EVERY_N == 0:
            log.info("Published %d / %d events (%.1f%%)",
                     i + 1, total, (i + 1) / total * 100)

        if REPLAY_DELAY > 0:
            time.sleep(REPLAY_DELAY)

    # Flush ensures all buffered messages are sent before script exits
    producer.flush()
    producer.close()
    log.info("Done. Published all %d events across 5 Kafka topics.", total)


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Step 1: create topics (idempotent — safe to re-run)
    setup_topics()

    # Step 2: load and join CSVs
    order_events, cart, payment_events, user_events, review_events = load_data()

    # Step 3: replay all events chronologically into Kafka
    produce_events(order_events, cart, payment_events, user_events, review_events)
