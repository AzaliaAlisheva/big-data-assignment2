#!/bin/bash
echo "Searching for query $1..."

set -e

source .venv/bin/activate

# Python of the driver (/app/.venv/bin/python)
export PYSPARK_DRIVER_PYTHON=$(which python) 

# Python of the excutor (./.venv/bin/python)
export PYSPARK_PYTHON=./.venv/bin/python

# Cassandra/ScyllaDB connection settings
CASSANDRA_HOST=cassandra-server

# Run Spark job
spark-submit \
    --master yarn \
    --archives /app/.venv.tar.gz#.venv \
    --jars /jars/spark-cassandra-connector-assembly_2.12-3.5.1.jar \
    --conf spark.driver.memory=2g \
    --conf spark.driver.memoryOverhead=512m \
    --conf spark.executor.memory=512m \
    --conf spark.executor.memoryOverhead=256m \
    --conf spark.cassandra.connection.host=${CASSANDRA_HOST} \
    --conf spark.sql.extensions=com.datastax.spark.connector.CassandraSparkExtensions \
    query.py $1 2>/dev/null