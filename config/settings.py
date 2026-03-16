"""
config/settings.py

Single source of truth for all pipeline configuration.
Every pipeline file imports from here — nothing is hardcoded elsewhere.

Each value reads from an environment variable first, then falls back
to the default. This means local development works with zero setup,
and any value can be overridden in production via environment variables.
"""

import os

# ─────────────────────────────────────────────────────────────
# KAFKA
# External: used by the Python producer running on the host machine.
# Internal: used by Spark jobs running inside the Docker network.
# ─────────────────────────────────────────────────────────────

KAFKA_BROKER_EXTERNAL = os.getenv("KAFKA_BROKER_EXTERNAL", "localhost:9092")
KAFKA_BROKER_INTERNAL = os.getenv("KAFKA_BROKER_INTERNAL", "kafka:29092")

# Topic name → (partition count, partition key column)
TOPICS = {
    "order_events":   (3, "order_id"),
    "cart_events":    (3, "order_id"),
    "payment_events": (3, "order_id"),
    "user_events":    (2, "customer_id"),
    "review_events":  (2, "order_id"),
}

# ─────────────────────────────────────────────────────────────
# PATHS
# ─────────────────────────────────────────────────────────────

DATA_DIR        = os.getenv("DATA_DIR",        "data/olist")
WAREHOUSE_PATH  = os.getenv("WAREHOUSE_PATH",  "/opt/warehouse")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/opt/warehouse/checkpoints")
RESULTS_PATH    = os.getenv("RESULTS_PATH",    "/opt/warehouse/results")

# ─────────────────────────────────────────────────────────────
# PRODUCER
# ─────────────────────────────────────────────────────────────

# Seconds to sleep between published events.
# Set to 0.0 to replay as fast as possible (useful for development).
REPLAY_DELAY = float(os.getenv("REPLAY_DELAY", "0.01"))

# Minutes between each synthesized cart item timestamp.
CART_ITEM_INTERVAL_MINUTES = int(os.getenv("CART_ITEM_INTERVAL_MINUTES", "5"))

# Print a progress log line every N events published.
LOG_EVERY_N = int(os.getenv("LOG_EVERY_N", "1000"))

# ─────────────────────────────────────────────────────────────
# SPARK
# ─────────────────────────────────────────────────────────────

SPARK_MASTER            = os.getenv("SPARK_MASTER",            "spark://spark-master:7077")
SHUFFLE_PARTITIONS      = int(os.getenv("SHUFFLE_PARTITIONS",  "20"))
WATERMARK_DURATION      = os.getenv("WATERMARK_DURATION",      "10 minutes")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "10000"))
TRIGGER_INTERVAL        = os.getenv("TRIGGER_INTERVAL",        "30 seconds")
COALESCE_FILES          = int(os.getenv("COALESCE_FILES",      "4"))

# Number of rows to preview in terminal for each analytics query.
PREVIEW_ROWS = int(os.getenv("PREVIEW_ROWS", "20"))
