#!/bin/bash

source .venv/bin/activate


# Python of the driver (/app/.venv/bin/python)
export PYSPARK_DRIVER_PYTHON=$(which python) 


unset PYSPARK_PYTHON

hdfs dfs -rm -r -f /data
hdfs dfs -rm -r -f /input/data

hdfs dfs -put -f q.parquet / 2>/dev/null && \
    spark-submit prepare_data.py 2>/dev/null && \
    echo "Putting data to hdfs" && \
    hdfs dfs -put data / 2>/dev/null && \
    hdfs dfs -ls /data 2>/dev/null && \
    hdfs dfs -ls /input/data 2>/dev/null && \
    echo "done data preparation!"
