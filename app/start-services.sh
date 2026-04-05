#!/bin/bash
# This will run only by the master node

# starting HDFS daemons
$HADOOP_HOME/sbin/start-dfs.sh

# starting Yarn daemons
$HADOOP_HOME/sbin/start-yarn.sh
# yarn --daemon start resourcemanager

# Start mapreduce history server
mapred --daemon start historyserver


# track process IDs of services
jps -lm

# subtool to perform administrator functions on HDFS
# outputs a brief report on the overall HDFS filesystem
hdfs dfsadmin -report

# If namenode in safemode then leave it
hdfs dfsadmin -safemode forceExit

if ! hdfs dfs -test -d /apps/spark/jars; then
    # Create the directory
    hdfs dfs -mkdir -p /apps/spark/jars
    hdfs dfs -chmod 744 /apps/spark/jars
    
    # Copy all jars to HDFS
    echo "Copying jars to HDFS..."
    hdfs dfs -put /usr/local/spark/jars/* /apps/spark/jars/
    hdfs dfs -chmod +rx /apps/spark/jars/*
    
    echo "/apps/spark/jars created and populated"
fi


# print version of Scala of Spark
scala -version

# track process IDs of services
jps -lm

# Create a directory for root user on HDFS
hdfs dfs -mkdir -p /user/root

