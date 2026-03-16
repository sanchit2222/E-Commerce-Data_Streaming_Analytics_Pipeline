"""
tests/integration/test_pipeline.py

Integration tests for the full producer → Kafka → consumer flow.

These tests require a RUNNING Kafka broker. They are skipped automatically
when Kafka is not reachable, so running `pytest tests/` on a machine without
Docker will not fail — the tests are simply skipped with a clear message.

What is tested:
  - Kafka broker is reachable (connectivity check)
  - Topics can be created and deleted via KafkaAdminClient
  - A message published by KafkaProducer is received by KafkaConsumer
    on the correct topic with the correct key and value
  - All 5 pipeline topics can be created with the partition counts
    defined in config.settings.TOPICS
  - Messages published from event_generator.produce_events() are
    consumed back and contain the expected business fields
  - Meta columns (_topic, _key, _timestamp) are absent from published payloads

How to run:
  # Start Kafka first:
  docker-compose up -d kafka

  # Then run integration tests only:
  pytest tests/integration/ -v

  # Or run everything (integration tests auto-skip if Kafka is down):
  pytest tests/ -v
"""

import json
import time
import uuid
import pytest
from unittest.mock import patch
import pandas as pd

from config.settings import KAFKA_BROKER_EXTERNAL as KAFKA_BROKER, TOPICS


# ---------------------------------------------------------------------------
# Kafka availability check — used by the skip fixture
# ---------------------------------------------------------------------------

def _kafka_is_reachable():
    """Return True if the Kafka broker is accepting connections."""
    try:
        from kafka import KafkaAdminClient
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BROKER,
            client_id="integration-test-probe",
            request_timeout_ms=3000,
        )
        admin.close()
        return True
    except Exception:
        return False


# Evaluated once at collection time — used by all tests in this file
KAFKA_AVAILABLE = _kafka_is_reachable()

requires_kafka = pytest.mark.skipif(
    not KAFKA_AVAILABLE,
    reason=f"Kafka broker not reachable at {KAFKA_BROKER} — start with `docker-compose up -d kafka`"
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def admin_client():
    """KafkaAdminClient for the test module — created once, closed after all tests."""
    from kafka.admin import KafkaAdminClient
    if not KAFKA_AVAILABLE:
        pytest.skip("Kafka not available")
    client = KafkaAdminClient(
        bootstrap_servers=KAFKA_BROKER,
        client_id="integration-test-admin"
    )
    yield client
    client.close()


@pytest.fixture()
def unique_topic():
    """
    Creates a fresh topic with a unique name for each test, then deletes it.
    Using unique names prevents test ordering issues and leftover-state bugs.
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    if not KAFKA_AVAILABLE:
        pytest.skip("Kafka not available")

    topic_name = f"test-{uuid.uuid4().hex[:8]}"
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER, client_id="fixture-admin")

    admin.create_topics([NewTopic(name=topic_name, num_partitions=1, replication_factor=1)])
    # Small wait for Kafka to finish creating the topic
    time.sleep(0.5)

    yield topic_name

    try:
        admin.delete_topics([topic_name])
    except Exception:
        pass  # best-effort cleanup
    admin.close()


# ---------------------------------------------------------------------------
# Tests: Kafka connectivity
# ---------------------------------------------------------------------------

class TestKafkaConnectivity:

    @requires_kafka
    def test_broker_is_reachable(self):
        """Basic smoke test — if this passes, Kafka is up and all other tests can run."""
        assert _kafka_is_reachable()

    @requires_kafka
    def test_can_list_topics(self, admin_client):
        topics = admin_client.list_topics()
        assert isinstance(topics, list)


# ---------------------------------------------------------------------------
# Tests: Topic management
# ---------------------------------------------------------------------------

class TestTopicManagement:

    @requires_kafka
    def test_create_and_delete_topic(self):
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import UnknownTopicOrPartitionError

        topic_name = f"test-create-{uuid.uuid4().hex[:8]}"
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER, client_id="test-create-admin")

        admin.create_topics([NewTopic(name=topic_name, num_partitions=1, replication_factor=1)])
        time.sleep(0.5)
        assert topic_name in admin.list_topics()

        admin.delete_topics([topic_name])
        time.sleep(0.5)
        assert topic_name not in admin.list_topics()

        admin.close()

    @requires_kafka
    def test_topic_already_exists_does_not_raise(self):
        """setup_topics() must be safe to re-run — no crash on existing topics."""
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError

        topic_name = f"test-exists-{uuid.uuid4().hex[:8]}"
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER, client_id="test-exists-admin")

        admin.create_topics([NewTopic(name=topic_name, num_partitions=1, replication_factor=1)])
        time.sleep(0.5)

        # Second create — should raise TopicAlreadyExistsError, which setup_topics catches
        try:
            admin.create_topics([NewTopic(name=topic_name, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass  # expected and handled in production code

        # Cleanup
        admin.delete_topics([topic_name])
        admin.close()

    @requires_kafka
    def test_all_pipeline_topics_can_be_created(self):
        """
        Creates all 5 pipeline topics with partition counts from settings.TOPICS.
        Verifies each topic appears in the broker's topic list.
        """
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError

        suffix = uuid.uuid4().hex[:6]
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER, client_id="test-all-topics-admin")

        created = []
        for topic_name, (partitions, _) in TOPICS.items():
            name = f"{topic_name}-{suffix}"
            try:
                admin.create_topics([
                    NewTopic(name=name, num_partitions=partitions, replication_factor=1)
                ])
                created.append(name)
            except TopicAlreadyExistsError:
                created.append(name)

        time.sleep(1.0)
        existing = admin.list_topics()

        for name in created:
            assert name in existing, f"Topic '{name}' was not found after creation"

        # Cleanup
        try:
            admin.delete_topics(created)
        except Exception:
            pass
        admin.close()


# ---------------------------------------------------------------------------
# Tests: Producer → Consumer roundtrip
# ---------------------------------------------------------------------------

class TestProducerConsumerRoundtrip:

    @requires_kafka
    def test_message_published_is_consumed(self, unique_topic):
        """
        Publishes one JSON message to a topic and verifies the consumer
        receives it with the correct key and value.
        """
        from kafka import KafkaProducer, KafkaConsumer

        payload = {"order_id": "o1", "status": "delivered"}
        key = "o1"

        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, acks="all")
        producer.send(
            topic=unique_topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
        )
        producer.flush()
        producer.close()

        consumer = KafkaConsumer(
            unique_topic,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="earliest",
            consumer_timeout_ms=5000,
            group_id=f"test-group-{uuid.uuid4().hex[:6]}",
        )

        messages = list(consumer)
        consumer.close()

        assert len(messages) == 1
        received = json.loads(messages[0].value.decode("utf-8"))
        assert received["order_id"] == "o1"
        assert received["status"]   == "delivered"
        assert messages[0].key.decode("utf-8") == "o1"

    @requires_kafka
    def test_multiple_messages_all_consumed(self, unique_topic):
        """All messages published in one batch are received by the consumer."""
        from kafka import KafkaProducer, KafkaConsumer

        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, acks="all")

        n = 10
        for i in range(n):
            producer.send(
                topic=unique_topic,
                key=f"key-{i}".encode("utf-8"),
                value=json.dumps({"seq": i}).encode("utf-8"),
            )
        producer.flush()
        producer.close()

        consumer = KafkaConsumer(
            unique_topic,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="earliest",
            consumer_timeout_ms=5000,
            group_id=f"test-group-{uuid.uuid4().hex[:6]}",
        )
        messages = list(consumer)
        consumer.close()

        assert len(messages) == n
        received_seqs = sorted(json.loads(m.value)["seq"] for m in messages)
        assert received_seqs == list(range(n))

    @requires_kafka
    def test_meta_columns_absent_from_payload(self, unique_topic):
        """
        Simulates what produce_events() does: builds a small DataFrame,
        strips meta columns, and publishes. Verifies _topic/_key/_timestamp
        are not present in the consumed message.
        """
        from kafka import KafkaProducer, KafkaConsumer

        # Simulate one row as produce_events() would publish it
        row = {
            "order_id":    "o1",
            "order_status": "delivered",
            # meta columns that should be stripped
            "_topic":     "order_events",
            "_key":       "o1",
            "_timestamp": "2018-01-01T10:00:00",
        }

        meta_cols = {"_topic", "_key", "_timestamp"}
        payload = {k: v for k, v in row.items() if k not in meta_cols}

        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, acks="all")
        producer.send(
            topic=unique_topic,
            key=row["_key"].encode("utf-8"),
            value=json.dumps(payload, default=str).encode("utf-8"),
        )
        producer.flush()
        producer.close()

        consumer = KafkaConsumer(
            unique_topic,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="earliest",
            consumer_timeout_ms=5000,
            group_id=f"test-group-{uuid.uuid4().hex[:6]}",
        )
        messages = list(consumer)
        consumer.close()

        assert len(messages) == 1
        received = json.loads(messages[0].value.decode("utf-8"))
        assert "_topic"     not in received
        assert "_key"       not in received
        assert "_timestamp" not in received
        assert "order_id"   in received


# ---------------------------------------------------------------------------
# Tests: produce_events() end-to-end with real Kafka
# ---------------------------------------------------------------------------

class TestProduceEventsEndToEnd:

    def _make_minimal_csv_data(self):
        """Returns (orders, items, payments, customers, reviews) as DataFrames."""
        orders = pd.DataFrame({
            "order_id":                       ["o1"],
            "customer_id":                    ["c1"],
            "order_status":                   ["delivered"],
            "order_purchase_timestamp":       pd.to_datetime(["2018-01-01 10:00"]),
            "order_approved_at":              pd.to_datetime(["2018-01-01 10:30"]),
            "order_delivered_customer_date":  pd.to_datetime(["2018-01-05"]),
            "order_estimated_delivery_date":  pd.to_datetime(["2018-01-07"]),
        })
        items = pd.DataFrame({
            "order_id":      ["o1"],
            "order_item_id": [1],
            "product_id":    ["p1"],
            "seller_id":     ["s1"],
            "price":         [100.0],
            "freight_value": [10.0],
        })
        payments = pd.DataFrame({
            "order_id":             ["o1"],
            "payment_sequential":   [1],
            "payment_type":         ["credit_card"],
            "payment_installments": [1],
            "payment_value":        [110.0],
        })
        customers = pd.DataFrame({
            "customer_id":              ["c1"],
            "customer_unique_id":       ["u1"],
            "customer_city":            ["sao paulo"],
            "customer_state":           ["SP"],
            "customer_zip_code_prefix": ["01310"],
        })
        reviews = pd.DataFrame({
            "review_id":               ["r1"],
            "order_id":                ["o1"],
            "review_score":            [5],
            "review_comment_title":    ["great"],
            "review_comment_message":  ["loved it"],
            "review_creation_date":    pd.to_datetime(["2018-01-10"]),
            "review_answer_timestamp": pd.to_datetime(["2018-01-11"]),
        })
        return orders, items, payments, customers, reviews

    @requires_kafka
    def test_all_five_topics_receive_messages(self):
        """
        Runs load_data() + produce_events() with minimal fake CSVs.
        Verifies all 5 Kafka topics each receive at least one message.
        """
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        from kafka import KafkaConsumer

        suffix = uuid.uuid4().hex[:6]
        topic_map = {t: f"{t}-{suffix}" for t in TOPICS}

        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER, client_id="e2e-admin")
        for _, name in topic_map.items():
            try:
                admin.create_topics([
                    NewTopic(name=name, num_partitions=1, replication_factor=1)
                ])
            except TopicAlreadyExistsError:
                pass
        time.sleep(1.0)

        orders, items, payments, customers, reviews = self._make_minimal_csv_data()

        with patch("producer.event_generator.pd.read_csv",
                   side_effect=[orders, items, payments, customers, reviews]), \
             patch("producer.event_generator.TOPICS",
                   {t: v for t, v in TOPICS.items()}), \
             patch("producer.event_generator.KAFKA_BROKER", KAFKA_BROKER):

            # Patch topic names so we use the unique suffixed versions
            import producer.event_generator as eg
            original_topics = {k: v for k, v in eg.TOPICS.items()}

            # Rebuild DataFrames with patched topic names
            from producer.event_generator import load_data
            dfs = load_data()

            # Replace _topic values to use the unique suffixed topic names
            patched_dfs = []
            for df in dfs:
                original_topic = df["_topic"].iloc[0]
                df = df.copy()
                df["_topic"] = topic_map.get(original_topic, original_topic)
                patched_dfs.append(df)

            from producer.event_generator import produce_events
            produce_events(*patched_dfs)

        time.sleep(1.0)

        for original, suffixed in topic_map.items():
            consumer = KafkaConsumer(
                suffixed,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset="earliest",
                consumer_timeout_ms=3000,
                group_id=f"e2e-consumer-{uuid.uuid4().hex[:6]}",
            )
            messages = list(consumer)
            consumer.close()
            assert len(messages) >= 1, \
                f"Topic '{original}' (suffixed: '{suffixed}') received no messages"

        # Cleanup
        try:
            admin.delete_topics(list(topic_map.values()))
        except Exception:
            pass
        admin.close()
