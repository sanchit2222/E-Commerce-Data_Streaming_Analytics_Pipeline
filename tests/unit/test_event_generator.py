"""
tests/unit/test_event_generator.py

Unit tests for producer/event_generator.py.

These tests run entirely in-process — no Kafka broker, no CSV files.
All external dependencies (KafkaAdminClient, KafkaProducer, pd.read_csv)
are replaced with mocks so tests pass without any Docker containers running.

What is tested:
  - setup_topics: topics are created from the TOPICS config dict;
    TopicAlreadyExistsError is caught and does not raise
  - load_data: order_events, cart_events, payment_events, user_events,
    review_events are built correctly from minimal fake DataFrames
  - produce_events: every event reaches KafkaProducer.send() on the
    correct topic; meta columns (_topic, _key, _timestamp) are stripped
    from the JSON payload; rows with null timestamps are dropped
"""

import json
import pytest
import pandas as pd
from unittest.mock import MagicMock, patch, call
from kafka.errors import TopicAlreadyExistsError


# ---------------------------------------------------------------------------
# Helpers — minimal fake DataFrames that mirror the real CSV columns
# ---------------------------------------------------------------------------

def make_orders():
    return pd.DataFrame({
        "order_id":                       ["o1", "o2"],
        "customer_id":                    ["c1", "c2"],
        "order_status":                   ["delivered", "shipped"],
        "order_purchase_timestamp":       pd.to_datetime(["2018-01-01 10:00", "2018-01-02 11:00"]),
        "order_approved_at":              pd.to_datetime(["2018-01-01 10:30", "2018-01-02 11:30"]),
        "order_delivered_customer_date":  pd.to_datetime(["2018-01-05", pd.NaT]),
        "order_estimated_delivery_date":  pd.to_datetime(["2018-01-07", "2018-01-08"]),
    })


def make_items():
    return pd.DataFrame({
        "order_id":       ["o1", "o1", "o2"],
        "order_item_id":  [1,    2,    1],
        "product_id":     ["p1", "p2", "p3"],
        "seller_id":      ["s1", "s1", "s2"],
        "price":          [100.0, 50.0, 200.0],
        "freight_value":  [10.0,  5.0,  20.0],
    })


def make_payments():
    return pd.DataFrame({
        "order_id":           ["o1", "o2"],
        "payment_sequential": [1,    1],
        "payment_type":       ["credit_card", "boleto"],
        "payment_installments": [1, 1],
        "payment_value":      [110.0, 220.0],
    })


def make_customers():
    return pd.DataFrame({
        "customer_id":         ["c1", "c2"],
        "customer_unique_id":  ["u1", "u2"],
        "customer_city":       ["sao paulo", "rio"],
        "customer_state":      ["SP", "RJ"],
        "customer_zip_code_prefix": ["01310", "20040"],
    })


def make_reviews():
    return pd.DataFrame({
        "review_id":               ["r1", "r2"],
        "order_id":                ["o1", "o2"],
        "review_score":            [5, 3],
        "review_comment_title":    [None, "ok"],
        "review_comment_message":  [None, "fine"],
        "review_creation_date":    pd.to_datetime(["2018-01-10", "2018-01-12"]),
        "review_answer_timestamp": pd.to_datetime(["2018-01-11", pd.NaT]),
    })


# ---------------------------------------------------------------------------
# Tests: setup_topics
# ---------------------------------------------------------------------------

class TestSetupTopics:

    @patch("producer.event_generator.KafkaAdminClient")
    def test_creates_all_topics(self, MockAdmin):
        """All topics defined in TOPICS config are submitted for creation."""
        from producer.event_generator import setup_topics
        from config.settings import TOPICS

        mock_admin = MagicMock()
        MockAdmin.return_value = mock_admin
        mock_admin.create_topics.return_value = None

        setup_topics()

        # one create_topics call per topic
        assert mock_admin.create_topics.call_count == len(TOPICS)
        mock_admin.close.assert_called_once()

    @patch("producer.event_generator.KafkaAdminClient")
    def test_already_existing_topics_do_not_raise(self, MockAdmin):
        """TopicAlreadyExistsError is swallowed — not re-raised."""
        from producer.event_generator import setup_topics

        mock_admin = MagicMock()
        MockAdmin.return_value = mock_admin
        mock_admin.create_topics.side_effect = TopicAlreadyExistsError()

        # should not raise
        setup_topics()
        mock_admin.close.assert_called_once()

    @patch("producer.event_generator.KafkaAdminClient")
    def test_topic_names_match_config(self, MockAdmin):
        """The topic names submitted to Kafka match the TOPICS config keys."""
        from producer.event_generator import setup_topics
        from config.settings import TOPICS

        mock_admin = MagicMock()
        MockAdmin.return_value = mock_admin

        submitted_names = []

        def capture(topic_list):
            submitted_names.append(topic_list[0].name)

        mock_admin.create_topics.side_effect = capture

        setup_topics()

        assert set(submitted_names) == set(TOPICS.keys())


# ---------------------------------------------------------------------------
# Tests: load_data
# ---------------------------------------------------------------------------

class TestLoadData:

    def _run_load_data(self):
        """Patch pd.read_csv to return fake DataFrames and call load_data()."""
        orders    = make_orders()
        items     = make_items()
        payments  = make_payments()
        customers = make_customers()
        reviews   = make_reviews()

        csv_map = {
            "orders":    orders,
            "items":     items,
            "payments":  payments,
            "customers": customers,
            "reviews":   reviews,
        }

        # pd.read_csv is called 5 times in order: orders, items, payments, customers, reviews
        side_effects = [orders, items, payments, customers, reviews]

        with patch("producer.event_generator.pd.read_csv", side_effect=side_effects):
            from producer.event_generator import load_data
            return load_data()

    def test_returns_five_dataframes(self):
        result = self._run_load_data()
        assert len(result) == 5

    def test_order_events_has_meta_columns(self):
        order_events, *_ = self._run_load_data()
        assert "_topic" in order_events.columns
        assert "_key" in order_events.columns
        assert "_timestamp" in order_events.columns

    def test_order_events_topic_value(self):
        order_events, *_ = self._run_load_data()
        assert (order_events["_topic"] == "order_events").all()

    def test_cart_events_topic_value(self):
        _, cart, *_ = self._run_load_data()
        assert (cart["_topic"] == "cart_events").all()

    def test_cart_events_row_count_matches_items(self):
        """cart_events has one row per item (3 items in fake data)."""
        _, cart, *_ = self._run_load_data()
        assert len(cart) == 3

    def test_cart_timestamps_before_purchase(self):
        """Synthesized cart timestamps must be <= order_purchase_timestamp."""
        _, cart, *_ = self._run_load_data()
        orders = make_orders()
        purchase_map = dict(zip(orders["order_id"], orders["order_purchase_timestamp"]))

        for _, row in cart.iterrows():
            purchase = purchase_map[row["order_id"]]
            assert row["_timestamp"] <= purchase, (
                f"Cart timestamp {row['_timestamp']} is AFTER purchase {purchase}"
            )

    def test_payment_events_joined_with_timestamps(self):
        *_, payment_events, _, _ = self._run_load_data()
        assert "_timestamp" in payment_events.columns
        assert payment_events["_timestamp"].notna().all()

    def test_user_events_keyed_by_customer_id(self):
        *_, user_events, _ = self._run_load_data()
        assert (user_events["_key"] == user_events["customer_id"]).all()

    def test_review_events_nulls_filled(self):
        """review_comment_title and review_comment_message nulls become empty strings."""
        *_, review_events = self._run_load_data()
        assert review_events["review_comment_title"].isna().sum() == 0
        assert review_events["review_comment_message"].isna().sum() == 0

    def test_cart_events_no_internal_column(self):
        """_n_items helper column is dropped before returning."""
        _, cart, *_ = self._run_load_data()
        assert "_n_items" not in cart.columns


# ---------------------------------------------------------------------------
# Tests: produce_events
# ---------------------------------------------------------------------------

class TestProduceEvents:

    def _build_inputs(self):
        """Build the 5 DataFrames that produce_events expects."""
        orders    = make_orders()
        items     = make_items()
        payments  = make_payments()
        customers = make_customers()
        reviews   = make_reviews()

        side_effects = [orders, items, payments, customers, reviews]

        with patch("producer.event_generator.pd.read_csv", side_effect=side_effects):
            from producer.event_generator import load_data
            return load_data()

    @patch("producer.event_generator.KafkaProducer")
    def test_send_called_for_every_event(self, MockProducer):
        """producer.send() is called once per event row."""
        from producer.event_generator import produce_events

        mock_producer = MagicMock()
        MockProducer.return_value = mock_producer

        args = self._build_inputs()
        total_rows = sum(len(df) for df in args)

        produce_events(*args)

        assert mock_producer.send.call_count == total_rows

    @patch("producer.event_generator.KafkaProducer")
    def test_meta_columns_stripped_from_payload(self, MockProducer):
        """_topic, _key, _timestamp do not appear in the JSON value sent to Kafka."""
        from producer.event_generator import produce_events

        mock_producer = MagicMock()
        MockProducer.return_value = mock_producer

        args = self._build_inputs()
        produce_events(*args)

        for send_call in mock_producer.send.call_args_list:
            value_bytes = send_call.kwargs.get("value") or send_call[1].get("value")
            payload = json.loads(value_bytes.decode("utf-8"))
            assert "_topic"     not in payload
            assert "_key"       not in payload
            assert "_timestamp" not in payload

    @patch("producer.event_generator.KafkaProducer")
    def test_correct_topic_per_event(self, MockProducer):
        """Each send call uses the topic stored in the row's _topic column."""
        from producer.event_generator import produce_events

        mock_producer = MagicMock()
        MockProducer.return_value = mock_producer

        args = self._build_inputs()
        produce_events(*args)

        topics_sent = [
            (call.kwargs.get("topic") or call[1].get("topic"))
            for call in mock_producer.send.call_args_list
        ]

        expected_topics = {"order_events", "cart_events", "payment_events",
                           "user_events", "review_events"}
        assert set(topics_sent) == expected_topics

    @patch("producer.event_generator.KafkaProducer")
    def test_null_timestamp_rows_are_dropped(self, MockProducer):
        """Rows where _timestamp is NaT are dropped before publishing."""
        from producer.event_generator import produce_events
        import pandas as pd

        mock_producer = MagicMock()
        MockProducer.return_value = mock_producer

        order_events, cart, payment_events, user_events, review_events = self._build_inputs()

        # Inject a row with a null timestamp into order_events
        null_row = order_events.iloc[[0]].copy()
        null_row["_timestamp"] = pd.NaT
        order_events_with_null = pd.concat([order_events, null_row], ignore_index=True)

        normal_total = sum(len(df) for df in [order_events, cart, payment_events,
                                               user_events, review_events])

        produce_events(order_events_with_null, cart, payment_events, user_events, review_events)

        # The injected null row should be dropped — send count stays the same
        assert mock_producer.send.call_count == normal_total

    @patch("producer.event_generator.KafkaProducer")
    def test_producer_flushed_and_closed(self, MockProducer):
        """producer.flush() and producer.close() are called after all events."""
        from producer.event_generator import produce_events

        mock_producer = MagicMock()
        MockProducer.return_value = mock_producer

        produce_events(*self._build_inputs())

        mock_producer.flush.assert_called_once()
        mock_producer.close.assert_called_once()
