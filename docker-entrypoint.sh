#!/bin/bash
# Starts Spark master or worker based on SPARK_MODE env var.

set -e

if [ "$SPARK_MODE" = "master" ]; then
    exec $SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master \
        --host "${SPARK_MASTER_HOST:-spark-master}" \
        --port 7077 \
        --webui-port 8080

elif [ "$SPARK_MODE" = "worker" ]; then
    exec $SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
        --cores "${SPARK_WORKER_CORES:-2}" \
        --memory "${SPARK_WORKER_MEMORY:-2g}" \
        --webui-port 8081 \
        "${SPARK_MASTER_URL:-spark://spark-master:7077}"

else
    exec "$@"
fi
