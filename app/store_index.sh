#!/bin/bash

set -e

# Cassandra/ScyllaDB connection settings
CASSANDRA_HOST=cassandra-server

# Run Spark job
spark-submit \
    --master yarn \
    --jars /jars/spark-cassandra-connector-assembly_2.12-3.5.1.jar \
    --conf spark.cassandra.connection.host=${CASSANDRA_HOST} \
    --conf spark.cassandra.output.consistency.level=ONE \
    --conf spark.cassandra.output.batch.size.rows=10 \
    --conf spark.cassandra.output.concurrent.writes=5 \
    --conf spark.sql.shuffle.partitions=4 \
    --conf spark.sql.extensions=com.datastax.spark.connector.CassandraSparkExtensions \
    app.py 2>/dev/null

### --jars /jars/spark-cassandra-connector-assembly_2.12-3.5.1.jar \
### can be replaced by
### --packages com.datastax.spark:spark-cassandra-connector_2.12:3.4.1 \
### but requires waiting