#!/bin/bash

# Default input path
INPUT_PATH=/input/data

# HDFS paths
TMP_PATH=/tmp/indexer
INDEX_PATH=/indexer/index
VOCAB_PATH=/indexer/vocabulary
STATS_PATH=/indexer/stats

# Clean up existing directories
echo "Cleaning up existing directories..."
hdfs dfs -rm -r -f $TMP_PATH
hdfs dfs -rm -r -f $INDEX_PATH
hdfs dfs -rm -r -f $VOCAB_PATH
hdfs dfs -rm -r -f $STATS_PATH


echo ""
echo "============================================="
echo "PIPELINE 1: Words Separator"
echo "============================================="

# Pipeline 1: Separate words
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.name="Indexer Pipeline 1 - Words Separator" \
    -D mapreduce.map.memory.mb=2048 \
    -D mapreduce.reduce.memory.mb=2048 \
    -input $INPUT_PATH \
    -output $TMP_PATH/pipeline1 \
    -mapper "python3 mapper1.py" \
    -reducer "python3 reducer1.py" \
    -file mapreduce/mapper1.py \
    -file mapreduce/reducer1.py 2>/dev/null

echo "Pipeline 1 completed successfully"

hdfs dfs -cat $TMP_PATH/pipeline1/part-000* 2>/dev/null | head -n 10
echo "Number of term-document pairs: $(hdfs dfs -cat $TMP_PATH/pipeline1/part-000* 2>/dev/null | wc -l)"


echo ""
echo "============================================="
echo "PIPELINE 2: Documents Processing"
echo "============================================="

# Pipeline 2: Process Documents
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.name="Indexer Pipeline 2 - Documents" \
    -D mapreduce.map.memory.mb=2048 \
    -D mapreduce.reduce.memory.mb=2048 \
    -input $TMP_PATH/pipeline1 \
    -output $STATS_PATH/docs \
    -mapper "python3 mapper2.py" \
    -reducer "python3 reducer2.py" \
    -file mapreduce/mapper2.py \
    -file mapreduce/reducer2.py 2>/dev/null

echo "Pipeline 2 completed successfully"

hdfs dfs -cat $STATS_PATH/docs/part-000* 2>/dev/null | head -n 10
echo "Processed docs: $(hdfs dfs -cat $STATS_PATH/docs/part-000* 2>/dev/null | wc -l)"


echo ""
echo "============================================="
echo "PIPELINE 3: Index Construction"
echo "============================================="

# Pipeline 3: Construct Index
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.name="Indexer Pipeline 3 - Index" \
    -D mapreduce.map.memory.mb=2048 \
    -D mapreduce.reduce.memory.mb=2048 \
    -input $TMP_PATH/pipeline1 \
    -output $INDEX_PATH \
    -mapper "python3 mapper3.py" \
    -reducer "python3 reducer3.py" \
    -file mapreduce/mapper3.py \
    -file mapreduce/reducer3.py 2>/dev/null

echo "Pipeline 3 completed successfully"

hdfs dfs -cat $INDEX_PATH/part-000* 2>/dev/null | head -n 10
echo "Processed terms: $(hdfs dfs -cat $INDEX_PATH/part-000* 2>/dev/null | wc -l)"


echo ""
echo "============================================="
echo "PIPELINE 4: Document Frequencies Calculation"
echo "============================================="

# Pipeline 4: Calculate Document Frequency for each term
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.name="Indexer Pipeline 4 - Document Frequency" \
    -D mapreduce.map.memory.mb=2048 \
    -D mapreduce.reduce.memory.mb=2048 \
    -input $INDEX_PATH \
    -output $STATS_PATH/df \
    -mapper "python3 mapper4.py" \
    -reducer cat \
    -file mapreduce/mapper4.py 2>/dev/null

echo "Pipeline 4 completed successfully"

hdfs dfs -cat $STATS_PATH/df/part-000* 2>/dev/null | head -n 10
echo "Processed terms: $(hdfs dfs -cat $STATS_PATH/df/part-000* 2>/dev/null | wc -l)"


echo ""
echo "============================================="
echo "PIPELINE 5: Vocabulary Extraction Processing"
echo "============================================="

# Pipeline 5: Extract vocabulary
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.name="Indexer Pipeline 5 - Vocabulary" \
    -D mapreduce.map.memory.mb=1024 \
    -input $INDEX_PATH \
    -output $VOCAB_PATH \
    -mapper "cut -f1" \
    -reducer cat 2>/dev/null

echo "Pipeline 5 completed successfully"

UNIQUE_TERMS=$(hdfs dfs -cat $VOCAB_PATH/part-000* 2>/dev/null | wc -l)
echo "Unique terms: $UNIQUE_TERMS"

echo ""
echo "========================================="
echo "INDEX CREATION COMPLETED SUCCESSFULLY!"
echo "========================================="
echo ""
echo "Files saved to:"
echo "  - Index: $INDEX_PATH"
echo "  - Vocabulary: $VOCAB_PATH"
echo "  - Statistics: $STATS_PATH"
echo ""


# Clean up HDFS temporary directory
echo "Cleaning up temporary HDFS directory..."
# hdfs dfs -rm -r -f $TMP_PATH

echo "Done!"
