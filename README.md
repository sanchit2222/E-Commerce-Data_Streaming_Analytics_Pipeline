# E-Commerce Data Pipeline

A production-style streaming and batch data pipeline built on the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle). Raw CSV files are replayed as real-time events into Apache Kafka, consumed by Apache Spark Structured Streaming into a Bronze/Silver/Gold data lakehouse, and finally analysed with Spark SQL to answer 20 business questions.

---

## Table of Contents

1. [Dataset](#1-dataset)
2. [Architecture Overview](#2-architecture-overview)
3. [Project Structure](#3-project-structure)
4. [Data Flow — Step by Step](#4-data-flow--step-by-step)
   - [Step 1 — CSV Inputs](#step-1--csv-inputs)
   - [Step 2 — Kafka Producer (event_generator.py)](#step-2--kafka-producer-event_generatorpy)
   - [Step 3 — Spark Structured Streaming (streaming_job.py)](#step-3--spark-structured-streaming-streaming_jobpy)
   - [Step 4 — Bronze Layer](#step-4--bronze-layer)
   - [Step 5 — Silver Layer](#step-5--silver-layer)
   - [Step 6 — Batch Job (daily_aggregates.py)](#step-6--batch-job-daily_aggregatespy)
   - [Step 7 — Gold Layer (Star Schema)](#step-7--gold-layer-star-schema)
   - [Step 8 — SQL Analytics (business_queries.py)](#step-8--sql-analytics-business_queriespy)
5. [Kafka Topics](#5-kafka-topics)
6. [Star Schema](#6-star-schema)
7. [Business Analytics Queries](#7-business-analytics-queries)
8. [Infrastructure](#8-infrastructure)
9. [Configuration](#9-configuration)
10. [Getting Started](#10-getting-started)
11. [Running the Pipeline](#11-running-the-pipeline)
12. [Testing](#12-testing)
13. [Makefile Reference](#13-makefile-reference)

---

## 1. Dataset

**Source:** Olist Brazilian E-Commerce Public Dataset (Kaggle)
**Size:** 99,441 orders — September 2016 to October 2018

The dataset is spread across 9 CSV files, each representing a different domain of the e-commerce business:

| CSV File | Rows | Description |
|---|---|---|
| `olist_orders_dataset.csv` | 99,441 | Order lifecycle — status, timestamps, customer link |
| `olist_order_items_dataset.csv` | 112,650 | Line items — product, seller, price, freight per item |
| `olist_order_payments_dataset.csv` | 103,886 | Payments — type, installments, value |
| `olist_customers_dataset.csv` | 99,441 | Customer location — city, state, zip code |
| `olist_order_reviews_dataset.csv` | 99,224 | Customer reviews — score (1–5), comments, timestamps |
| `olist_sellers_dataset.csv` | 3,095 | Seller location — city, state, zip code |
| `olist_products_dataset.csv` | 32,951 | Product attributes — category, dimensions, weight, photos |
| `olist_geolocation_dataset.csv` | 1,000,163 | Zip code coordinates — lat/lng for distance analytics |
| `product_category_name_translation.csv` | 71 | Portuguese → English category name translations |

**All 9 CSVs are used.** The first 5 are replayed as Kafka events. The last 4 are loaded directly as static dimension tables in the batch job.

---

## 2. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  HOST MACHINE                                                               │
│                                                                             │
│   data/olist/*.csv                                                          │
│         │                                                                   │
│         ▼                                                                   │
│   producer/event_generator.py   ──────────────────────────────────────────►│
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼  localhost:9092
┌─────────────────────────────────────────────────────────────────────────────┐
│  DOCKER NETWORK (pipeline-network)                                          │
│                                                                             │
│   ┌──────────────┐     ┌──────────────────────────────────────────────┐    │
│   │  Zookeeper   │────►│  Kafka Broker                                │    │
│   │  :2181       │     │  Internal: kafka:29092                       │    │
│   └──────────────┘     │  External: localhost:9092                    │    │
│                        │                                              │    │
│                        │  Topics:                                     │    │
│                        │    order_events   (3 partitions)             │    │
│                        │    cart_events    (3 partitions)             │    │
│                        │    payment_events (3 partitions)             │    │
│                        │    user_events    (2 partitions)             │    │
│                        │    review_events  (2 partitions)             │    │
│                        └──────────────────────┬───────────────────────┘    │
│                                               │                            │
│                                               ▼  kafka:29092               │
│   ┌─────────────────────────────────────────────────────────────────────┐  │
│   │  Spark Cluster                                                      │  │
│   │                                                                     │  │
│   │  spark-master (:7077, UI :8081)                                     │  │
│   │  spark-worker (2 cores, 2GB)                                        │  │
│   │                                                                     │  │
│   │  streaming_job.py  ──►  warehouse/bronze/   (raw JSON)             │  │
│   │                    ──►  warehouse/silver/   (cleaned Parquet)       │  │
│   │                                                                     │  │
│   │  daily_aggregates.py  ──►  warehouse/gold/  (star schema Parquet)  │  │
│   │                                                                     │  │
│   │  business_queries.py  ──►  warehouse/results/ (analytics Parquet)  │  │
│   └─────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
│   Kafka UI  :8080  (browse topics, messages, consumer lag)                  │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Project Structure

```
E-Commerce-Data-Pipeline/
│
├── data/olist/                         # Raw CSV inputs (not committed to git)
│   ├── olist_orders_dataset.csv
│   ├── olist_order_items_dataset.csv
│   ├── olist_order_payments_dataset.csv
│   ├── olist_customers_dataset.csv
│   ├── olist_order_reviews_dataset.csv
│   ├── olist_sellers_dataset.csv
│   ├── olist_products_dataset.csv
│   ├── olist_geolocation_dataset.csv
│   └── product_category_name_translation.csv
│
├── producer/
│   └── event_generator.py              # Reads CSVs → publishes to 5 Kafka topics
│
├── spark_streaming/
│   └── streaming_job.py                # Kafka → Bronze (JSON) + Silver (Parquet)
│
├── batch_jobs/
│   └── daily_aggregates.py             # Silver → Gold star schema
│
├── sql_analytics/
│   └── business_queries.py             # Gold → 20 business analytics queries
│
├── config/
│   └── settings.py                     # Single source of truth for all config
│
├── tests/
│   ├── unit/
│   │   ├── test_event_generator.py     # Producer logic tests (17 tests)
│   │   ├── test_streaming_job.py       # Streaming schema + cleaning tests (21 tests)
│   │   └── test_daily_aggregates.py    # Batch transformation tests (37 tests)
│   ├── integration/
│   │   └── test_pipeline.py            # Producer → Kafka → Consumer tests (9 tests)
│   └── data_quality/
│       └── test_gold_layer.py          # Gold layer data quality tests (36 tests)
│
├── warehouse/                          # Written at runtime — not committed to git
│   ├── bronze/                         # Raw JSON (immutable audit log)
│   ├── silver/                         # Cleaned, typed Parquet
│   ├── gold/                           # Star schema Parquet
│   ├── results/                        # Analytics query outputs
│   └── checkpoints/                    # Spark streaming state
│
├── docker-compose.yml                  # Zookeeper, Kafka, Kafka-UI, Spark, Producer
├── Dockerfile                          # Custom image for the Python producer
├── Makefile                            # One-command pipeline runner
├── requirements.txt                    # Pinned Python dependencies
├── .env                                # Local environment variable overrides (not in git)
└── .env.example                        # Template for .env
```

---

## 4. Data Flow — Step by Step

### Step 1 — CSV Inputs

The pipeline starts with 9 raw CSV files downloaded from Kaggle and placed in `data/olist/`. These files are never modified — the pipeline reads them as source-of-truth inputs.

Five CSVs become **streaming events** (replayed through Kafka):

- Orders, order items, payments, customers, reviews

Four CSVs become **static dimensions** (loaded directly by the batch job):

- Sellers, products, geolocation, category translations

---

### Step 2 — Kafka Producer (`event_generator.py`)

**File:** `producer/event_generator.py`

The producer does three things:

**1. Creates all 5 Kafka topics** using `KafkaAdminClient` before sending any messages. If a topic already exists (e.g. producer is restarted), the error is caught and skipped — no crash.

**2. Loads and prepares 5 event DataFrames from CSVs:**

- `order_events` — one row per order, keyed by `order_id`
- `cart_events` — one row per item added to cart, keyed by `order_id`
  - `cart_events` timestamps are **synthesized** because Olist has no raw add-to-cart timestamps. Each item's timestamp is derived by counting back from `order_purchase_timestamp` by 5 minutes per item. This produces a realistic sequence: `item added → item added → ... → order placed → payment`.
  - Source: `olist_order_items` joined with `olist_orders` to get purchase timestamps
- `payment_events` — one row per payment record, keyed by `order_id`
- `user_events` — one row per customer, keyed by `customer_id`, timestamped at their first order
- `review_events` — one row per review, keyed by `order_id`, timestamped at `review_creation_date`

**3. Merges all 5 DataFrames into one master list**, sorts by `_timestamp`, and replays every event chronologically to its Kafka topic. Internal routing columns (`_topic`, `_key`, `_timestamp`) are stripped from the JSON payload before sending — only business fields are published.

```
CSV files
    │
    ├── olist_orders_dataset.csv          ──► order_events   topic
    ├── olist_order_items_dataset.csv  ┐
    ├── olist_orders_dataset.csv       ┘  ──► cart_events    topic  (joined + synthesized timestamps)
    ├── olist_order_payments_dataset.csv  ──► payment_events topic
    ├── olist_customers_dataset.csv       ──► user_events    topic
    └── olist_order_reviews_dataset.csv   ──► review_events  topic
```

---

### Step 3 — Spark Structured Streaming (`streaming_job.py`)

**File:** `spark_streaming/streaming_job.py`

Runs as a continuous Spark job (`spark-submit`). Subscribes to all 5 Kafka topics simultaneously and runs **10 concurrent streaming queries** (2 per topic: one Bronze writer, one Silver writer).

For each topic, Spark:
1. Reads raw bytes from Kafka
2. Casts the binary `value` column to a UTF-8 string
3. Parses the JSON string using an explicit `StructType` schema
4. Expands the parsed struct into flat columns alongside Kafka metadata

Each topic has its own schema that exactly mirrors what `event_generator.py` publishes. All timestamp fields are declared as `StringType` at parse time — they arrive as strings from JSON and are cast to `TimestampType` during Silver cleaning.

---

### Step 4 — Bronze Layer

**Path:** `warehouse/bronze/<topic>/year=.../month=.../day=.../hour=.../`

Bronze stores raw Kafka data exactly as received — nothing is cleaned or modified. It is the **immutable audit log** of the pipeline. If there is ever a bug in Silver or Gold, Bronze is the source for reprocessing.

What each Bronze record contains:
- `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp` — Kafka metadata
- `raw_json` — the original JSON string exactly as received from the producer
- `year`, `month`, `day`, `hour` — partition columns derived from Kafka ingestion timestamp
- `ingested_at` — when Spark wrote this row to Bronze

Format: **JSON files** (not Parquet) — to keep raw data human-readable.

---

### Step 5 — Silver Layer

**Path:** `warehouse/silver/<topic>/year=.../month=.../day=.../`

Silver is the cleaned, typed version of Bronze. The streaming job applies these transformations before writing Silver:

1. **Drop null primary key rows** — rows with no `order_id` or `customer_id` cannot be joined to anything and are discarded
2. **Cast string timestamps to `TimestampType`** — `order_purchase_timestamp`, `review_creation_date`, etc. are converted from string to proper timestamps
3. **Fill null string fields with `"unknown"`** — prevents null propagation into downstream joins
4. **Apply watermark** on the event timestamp — tells Spark to stop waiting for late data after `WATERMARK_DURATION` (default 10 minutes), enabling stateful streaming aggregations without unbounded memory growth
5. **Add partition and metadata columns** — `year`/`month`/`day` from the event timestamp, `processed_at` from current time
6. **Drop Kafka metadata columns** — `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `raw_value` are stripped; not needed downstream

Format: **Parquet** — columnar, compressed, natively supported by Spark without extra JARs.

---

### Step 6 — Batch Job (`daily_aggregates.py`)

**File:** `batch_jobs/daily_aggregates.py`

Runs once daily (or manually) after the streaming job has populated Silver. Reads all Silver datasets as static batch DataFrames and builds the Gold star schema.

**Inputs:**
- All 5 Silver Parquet datasets
- 4 static CSVs: `olist_sellers_dataset.csv`, `olist_products_dataset.csv`, `olist_geolocation_dataset.csv`, `product_category_name_translation.csv`

**Key transformations:**

- **Geolocation lookup** — the 1M-row geolocation CSV has ~52 GPS readings per zip code. These are deduplicated by averaging lat/lng per zip to produce one representative coordinate per zip. This lookup is joined to both `dim_customers` and `dim_sellers`.
- **dim_products** — Portuguese category names are translated to English by joining with `product_category_name_translation.csv`. Physical attributes (`product_weight_g`, dimensions) are cast to `DoubleType` — required for freight efficiency analytics.
- **dim_time** — built by collecting all unique dates from orders and reviews, then deriving `year`, `month`, `day`, `quarter`, `day_of_week`, `is_weekend`, `week_of_year`. `time_id` is an integer in `YYYYMMDD` format for fast filtering.
- **Fact tables** — partition columns (`year`/`month`/`day`) are derived from each fact's event timestamp. `fact_order_items` adds a `total_item_value = price + freight_value` derived column.

**Write mode:** Gold dimensions are written with `overwrite` (small tables, rebuilt fully each run). Gold facts use **dynamic partition overwrite** — only the partitions present in today's data are overwritten; historical partitions are untouched.

---

### Step 7 — Gold Layer (Star Schema)

**Path:** `warehouse/gold/`

The Gold layer is a star schema optimised for analytical queries. All tables are stored as Parquet.

```
                        ┌─────────────────┐
                        │   dim_time      │
                        │   time_id  (PK) │
                        └────────┬────────┘
                                 │
         ┌───────────────────────┼───────────────────────┐
         │                       │                       │
┌────────┴────────┐    ┌─────────┴───────┐    ┌─────────┴───────┐
│  dim_customers  │    │  fact_orders    │    │  fact_payments  │
│  customer_id PK │◄───│  order_id  PK  │───►│  order_id  FK  │
│  customer_      │    │  customer_id FK│    │  payment_type   │
│  unique_id      │    │  order_status  │    │  payment_value  │
│  lat / lng      │    │  timestamps    │    └─────────────────┘
└─────────────────┘    └──────┬──────┬──┘
                              │      │
                              │      └────────────────────────────┐
                              │                                   │
                    ┌─────────┴──────────┐             ┌──────────┴──────┐
                    │  fact_order_items  │             │  fact_reviews   │
                    │  order_id     FK   │             │  review_id PK   │
                    │  product_id   FK──►│dim_products │  order_id  FK   │
                    │  seller_id    FK──►│dim_sellers  │  review_score   │
                    │  price             │             │  comment fields │
                    │  freight_value     │             └─────────────────┘
                    │  total_item_value  │
                    └────────────────────┘

                    ┌──────────────────────┐
                    │  dim_payment_method  │
                    │  payment_method_id PK│
                    │  payment_type        │
                    │  payment_installments│
                    └──────────────────────┘
```

| Table | Grain | Rows (approx) |
|---|---|---|
| `fact_orders` | One row per order | ~99k |
| `fact_order_items` | One row per line item per order | ~113k |
| `fact_payments` | One row per payment record | ~104k |
| `fact_reviews` | One row per review | ~99k |
| `dim_customers` | One row per customer (per-order ID) | ~99k |
| `dim_products` | One row per product | ~33k |
| `dim_sellers` | One row per seller | ~3k |
| `dim_payment_method` | One row per payment type × installment combo | < 50 |
| `dim_time` | One row per unique calendar date | ~700 |

---

### Step 8 — SQL Analytics (`business_queries.py`)

**File:** `sql_analytics/business_queries.py`

Registers all 9 Gold tables as Spark SQL temp views and runs 20 business queries. Each query result is:
- **Printed** to terminal via `result.show()`
- **Written** to `warehouse/results/<query_name>/` as a single Parquet file

---

## 5. Kafka Topics

| Topic | Partitions | Partition Key | Source CSV |
|---|---|---|---|
| `order_events` | 3 | `order_id` | `olist_orders_dataset.csv` |
| `cart_events` | 3 | `order_id` | `olist_order_items` + `olist_orders` (joined) |
| `payment_events` | 3 | `order_id` | `olist_order_payments_dataset.csv` |
| `user_events` | 2 | `customer_id` | `olist_customers_dataset.csv` |
| `review_events` | 2 | `order_id` | `olist_order_reviews_dataset.csv` |

Topics are created programmatically via `KafkaAdminClient` in `event_generator.py`. Auto-topic creation is disabled in the Kafka broker config (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false'`).

All events using the same `order_id` as partition key land on the same partition — this preserves ordering of related events (cart add → order placed → payment → review) within each partition.

---

## 6. Star Schema

### Fact Tables

**`fact_orders`** — order lifecycle
- `order_id` (PK), `customer_id` (FK → dim_customers)
- `order_status`, `order_purchase_timestamp`, `order_approved_at`
- `order_delivered_customer_date`, `order_estimated_delivery_date`
- Partition: `year / month / day`

**`fact_order_items`** — line items
- `order_id` (FK → fact_orders), `order_item_id`, `product_id` (FK → dim_products), `seller_id` (FK → dim_sellers)
- `price`, `freight_value`, `total_item_value` (derived: price + freight)
- Partition: `year / month / day`

**`fact_payments`** — payment records
- `order_id` (FK → fact_orders), `payment_sequential`
- `payment_type`, `payment_installments`, `payment_value`
- Partition: `year / month / day`

**`fact_reviews`** — customer reviews
- `review_id` (PK), `order_id` (FK → fact_orders)
- `review_score` (1–5), `review_comment_title`, `review_comment_message`
- `review_creation_date`, `review_answer_timestamp`
- Partition: `year / month / day`

### Dimension Tables

**`dim_customers`** — customer profiles, enriched with avg lat/lng from geolocation
**`dim_products`** — product catalogue with English category names and physical attributes
**`dim_sellers`** — seller profiles with `seller_lat` / `seller_lng` from geolocation
**`dim_time`** — calendar dimension with `quarter`, `day_of_week`, `is_weekend`, `week_of_year`, `time_id` (YYYYMMDD integer)
**`dim_payment_method`** — distinct payment type × installment combinations with a surrogate key

---

## 7. Business Analytics Queries

### Group 1 — Revenue Analytics
| Query | Business Question |
|---|---|
| Q1a: Revenue by Product Category | Which categories generate the most revenue? |
| Q1b: Monthly Revenue Trend | How is revenue growing month over month? Includes 3-month moving average. |

### Group 2 — Seller Performance
| Query | Business Question |
|---|---|
| Q2a: Seller Quality Ranking | Which sellers have the best review scores, ranked? |
| Q2b: Seller Delivery Performance | Which seller states deliver fastest and on time? |

### Group 3 — Freight Efficiency
| Query | Business Question |
|---|---|
| Q3a: Freight Efficiency by Category | Which categories pay the most freight per kg shipped? |
| Q3b: Weight vs Freight Cost Buckets | Does freight cost scale linearly with product weight? |

### Group 4 — Customer Analytics
| Query | Business Question |
|---|---|
| Q4a: Customer Lifetime Value (CLV) | Who are the top 100 customers by total spend? |
| Q4b: RFM Segmentation | Segment all customers into Champions, Loyal, At Risk, Lost, etc. |

### Group 5 — Review Analytics
| Query | Business Question |
|---|---|
| Q5a: Review Score by Category | Which product categories receive the best/worst reviews? |
| Q5b: Satisfaction Trend by Month | Is customer satisfaction improving or declining over time? |
| Q5c: Review Response Time | How quickly does Olist respond to reviews, by score? |

### Group 6 — Payment Analytics
| Query | Business Question |
|---|---|
| Q6a: Payment Method Breakdown | What % of revenue comes from credit card vs boleto vs voucher? |
| Q6b: Installment Usage by Category | Which product categories use the most installments? |

### Group 7 — Geographic Analytics
| Query | Business Question |
|---|---|
| Q7a: Revenue by Customer State | Which Brazilian states generate the most revenue? |
| Q7b: Freight Cost vs Distance | Does freight cost correlate with seller-to-customer distance? Uses Haversine formula in SQL. |

### Group 8 — Order Status and Delivery
| Query | Business Question |
|---|---|
| Q8a: Order Status Breakdown | What % of orders are delivered, shipped, cancelled? |
| Q8b: On-Time Delivery Rate by Seller State | Which seller states deliver on time most reliably? |

### Group 9 — Top Products
| Query | Business Question |
|---|---|
| Q9a: Top 20 Products by Revenue | Which individual products earn the most? |
| Q9b: Top 3 Products per Category | What are the best-selling products within each category? |

### Group 10 — Cohort and Retention
| Query | Business Question |
|---|---|
| Q10a: Monthly Cohort Retention | Of customers who first bought in month X, how many returned in month X+1, X+2, …? |
| Q10b: Repeat vs One-Time Buyers | What % of revenue comes from repeat buyers vs customers who bought once? |

---

## 8. Infrastructure

All services run in Docker via `docker-compose.yml`:

| Service | Image | Port | Purpose |
|---|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.4.0` | 2181 | Kafka coordination — broker metadata, leader election |
| `kafka` | `confluentinc/cp-kafka:7.4.0` | 9092 (ext), 29092 (int) | Message bus — receives events from producer, serves to Spark |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.1` | 8080 | Browser dashboard — browse topics, messages, consumer lag |
| `spark-master` | `bitnami/spark:3.4.1` | 7077, 8081 (UI) | Cluster coordinator — assigns tasks to workers |
| `spark-worker` | `bitnami/spark:3.4.1` | — | Computation node — 2 cores, 2 GB RAM |
| `producer` | `./Dockerfile` (custom) | — | Reads CSVs, publishes to Kafka |

**Kafka listeners:**
- `PLAINTEXT://kafka:29092` — container-to-container (Spark worker uses this)
- `PLAINTEXT_HOST://localhost:9092` — host machine to container (Python producer uses this when run locally)

**Volumes mounted into Spark containers:**
- `./warehouse` → `/opt/warehouse` — read/write for Bronze, Silver, Gold, results
- `./spark_streaming` → `/opt/spark_streaming` — streaming job source code
- `./batch_jobs` → `/opt/batch_jobs` — batch job source code
- `./sql_analytics` → `/opt/sql_analytics` — analytics source code
- `./config` → `/opt/config` — settings.py shared with all Spark jobs
- `./data` → `/opt/data` — CSV files accessible to the batch job for static dimensions
- `./schemas` → `/opt/schemas` — reserved for Avro schemas

---

## 9. Configuration

All configuration lives in `config/settings.py`. Every value reads from an environment variable with a hardcoded default — no config is needed to run locally.

```python
KAFKA_BROKER_EXTERNAL = os.getenv("KAFKA_BROKER_EXTERNAL", "localhost:9092")
KAFKA_BROKER_INTERNAL = os.getenv("KAFKA_BROKER_INTERNAL", "kafka:29092")
DATA_DIR              = os.getenv("DATA_DIR",        "data/olist")
WAREHOUSE_PATH        = os.getenv("WAREHOUSE_PATH",  "/opt/warehouse")
REPLAY_DELAY          = float(os.getenv("REPLAY_DELAY", "0.01"))   # seconds between events
SHUFFLE_PARTITIONS    = int(os.getenv("SHUFFLE_PARTITIONS", "20"))
...
```

To override any value locally, copy `.env.example` to `.env` and edit:

```bash
cp .env.example .env
```

`.env` is listed in `.gitignore` — it is never committed.

---

## 10. Getting Started

### Prerequisites

- Docker Desktop (or Docker Engine + Docker Compose)
- Python 3.11+
- The Olist CSVs placed in `data/olist/`

### Install Python dependencies

```bash
pip install -r requirements.txt
```

### Set up environment variables

```bash
cp .env.example .env
# Edit .env if you need to override any defaults
```

### Start all Docker services

```bash
make up
# or
docker-compose up -d
```

Check services are healthy:
- Kafka UI: http://localhost:8080
- Spark Master UI: http://localhost:8081

---

## 11. Running the Pipeline

### Full pipeline (one command)

```bash
make pipeline
```

This runs all steps in sequence with appropriate wait times between each:
1. Starts Docker services
2. Waits 15 seconds for Kafka to initialise
3. Starts the Spark streaming job in the background
4. Waits 10 seconds for the streaming job to be ready
5. Runs the producer (publishes all CSV data to Kafka)
6. Waits 60 seconds for the final micro-batch to flush
7. Runs the batch job (Silver → Gold)
8. Runs the analytics queries (Gold → results)

### Individual steps

```bash
# Step 1: start infrastructure
make up

# Step 2: run streaming job (in the background, keep it running)
make stream &

# Step 3: run producer (publishes ~350k events to Kafka)
make produce

# Step 4: after streaming job has processed all events, run batch job
make batch

# Step 5: run analytics queries
make analytics
```

### Clean up

```bash
make down                 # stop Docker containers
make clean-warehouse      # delete all warehouse data
make clean-checkpoints    # delete only Spark checkpoints (keeps Bronze/Silver/Gold)
```

---

## 12. Testing

The test suite has 120 tests across three categories:

```bash
make test                 # run all tests
make test-unit            # unit tests only (no Docker needed)
make test-integration     # integration tests (requires Kafka running)
make test-quality         # data quality tests (requires Gold layer built)
```

| Category | File | Tests | Requires |
|---|---|---|---|
| Unit | `test_event_generator.py` | 17 | Nothing — all mocked |
| Unit | `test_streaming_job.py` | 21 | Local Spark (no cluster) |
| Unit | `test_daily_aggregates.py` | 37 | Local Spark (no cluster) |
| Integration | `test_pipeline.py` | 9 | Kafka running on localhost:9092 |
| Data Quality | `test_gold_layer.py` | 36 | Gold layer built in warehouse/ |

Integration and data quality tests **auto-skip** when their dependencies are not available — they never fail a build just because Docker is not running.

### Code quality

```bash
make lint                 # flake8 linter
make format               # auto-format with black
make format-check         # check formatting without changing files
```

---

## 13. Makefile Reference

| Command | Description |
|---|---|
| `make up` | Start all Docker services |
| `make down` | Stop all Docker services |
| `make logs` | Tail Docker logs |
| `make restart` | Restart all services |
| `make produce` | Run Kafka producer (CSV → Kafka) |
| `make stream` | Run Spark streaming job (Kafka → Bronze/Silver) |
| `make batch` | Run batch job (Silver → Gold) |
| `make analytics` | Run analytics queries (Gold → Results) |
| `make pipeline` | Run full pipeline end to end |
| `make test` | Run all tests |
| `make test-unit` | Run unit tests only |
| `make test-integration` | Run integration tests only |
| `make test-quality` | Run data quality tests only |
| `make lint` | Run flake8 linter |
| `make format` | Auto-format with black |
| `make format-check` | Check formatting without changing files |
| `make clean-warehouse` | Delete all warehouse data |
| `make clean-checkpoints` | Delete Spark checkpoints only |
| `make help` | Print this reference |
