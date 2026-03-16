# ─────────────────────────────────────────────────────────────
# E-Commerce Data Pipeline — Makefile
#
# Usage: make <target>
# Example: make up        → start all Docker services
#          make produce   → run the Kafka producer
#          make pipeline  → run the full pipeline end to end
# ─────────────────────────────────────────────────────────────

# ── Infrastructure ────────────────────────────────────────────

up:
	docker-compose up -d

down:
	docker-compose down

logs:
	docker-compose logs -f

restart:
	docker-compose restart

# ── Pipeline Steps ────────────────────────────────────────────

produce:
	python producer/event_generator.py

stream:
	docker exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 \
		/opt/spark_streaming/streaming_job.py

batch:
	docker exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/batch_jobs/daily_aggregates.py

analytics:
	docker exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/sql_analytics/business_queries.py

# ── Full Pipeline ─────────────────────────────────────────────
# Runs all steps in sequence.
# stream runs in the background so produce can send data into it.

pipeline: up
	@echo "Waiting 15 seconds for Kafka to initialize..."
	sleep 15
	$(MAKE) stream &
	@echo "Waiting 10 seconds for streaming job to start..."
	sleep 10
	$(MAKE) produce
	@echo "Waiting 60 seconds for streaming job to flush final micro-batch..."
	sleep 60
	$(MAKE) batch
	$(MAKE) analytics

# ── Testing & Code Quality ────────────────────────────────────

test:
	pytest tests/ -v

test-unit:
	pytest tests/unit/ -v

test-integration:
	pytest tests/integration/ -v

test-quality:
	pytest tests/data_quality/ -v

lint:
	flake8 producer/ spark_streaming/ batch_jobs/ sql_analytics/ config/ tests/

format:
	black producer/ spark_streaming/ batch_jobs/ sql_analytics/ config/ tests/

format-check:
	black --check producer/ spark_streaming/ batch_jobs/ sql_analytics/ config/ tests/

# ── Warehouse ─────────────────────────────────────────────────

clean-warehouse:
	@echo "Deleting all warehouse data (bronze, silver, gold, results, checkpoints)..."
	rm -rf warehouse/

clean-checkpoints:
	@echo "Deleting Spark checkpoints only..."
	rm -rf warehouse/checkpoints/

# ── Help ──────────────────────────────────────────────────────

help:
	@echo ""
	@echo "  E-Commerce Data Pipeline"
	@echo ""
	@echo "  Infrastructure:"
	@echo "    make up                 Start all Docker services"
	@echo "    make down               Stop all Docker services"
	@echo "    make logs               Tail Docker logs"
	@echo "    make restart            Restart all services"
	@echo ""
	@echo "  Pipeline Steps:"
	@echo "    make produce            Run Kafka producer (CSV → Kafka)"
	@echo "    make stream             Run Spark streaming job (Kafka → Bronze/Silver)"
	@echo "    make batch              Run batch job (Silver → Gold)"
	@echo "    make analytics          Run analytics queries (Gold → Results)"
	@echo "    make pipeline           Run full pipeline end to end"
	@echo ""
	@echo "  Testing:"
	@echo "    make test               Run all tests"
	@echo "    make test-unit          Run unit tests only"
	@echo "    make test-integration   Run integration tests only"
	@echo "    make test-quality       Run data quality tests only"
	@echo ""
	@echo "  Code Quality:"
	@echo "    make lint               Run flake8 linter"
	@echo "    make format             Auto-format with black"
	@echo "    make format-check       Check formatting without changing files"
	@echo ""
	@echo "  Warehouse:"
	@echo "    make clean-warehouse    Delete all warehouse data"
	@echo "    make clean-checkpoints  Delete Spark checkpoints only"
	@echo ""

.PHONY: up down logs restart produce stream batch analytics pipeline \
        test test-unit test-integration test-quality \
        lint format format-check \
        clean-warehouse clean-checkpoints help
