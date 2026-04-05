#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, explode, size, slice
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),  # Print to console
        logging.FileHandler('/app/index_loader.log')  # Also save to file
    ]
)

logger = logging.getLogger(__name__)

# Configuration
HDFS_PATH = os.environ.get('HDFS_PATH', 'hdfs://cluster-master:9000/indexer')
KEYSPACE = os.environ.get('KEYSPACE', 'search_index')

def create_spark_session():
    """Create Spark session with Cassandra connector configuration"""
    return SparkSession.builder \
        .appName("HDFS to Cassandra Index Loader") \
        .getOrCreate()

def load_docs(spark):
    """Load documents from HDFS to Cassandra docs table"""
    logger.info("Loading documents from HDFS...")
    
    # Read TSV file from HDFS
    docs_df = spark.read \
        .option("delimiter", "\t") \
        .option("header", "false") \
        .csv(f"{HDFS_PATH}/stats/docs") \
        .toDF("doc_id", "doc_title", "doc_length")
    
    # Convert data types
    docs_df = docs_df \
        .withColumn("doc_id", col("doc_id").cast("int")) \
        .withColumn("doc_length", col("doc_length").cast("int"))
    
    count = docs_df.count()
    logger.info(f"Read {count} documents from HDFS")
    
    # Write to Cassandra (append mode)
    docs_df.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .options(table="docs", keyspace=KEYSPACE) \
        .save()
    
    logger.info(f"Loaded {count} documents to Cassandra")
    return count

def load_terms(spark):
    logger.info("Loading terms from HDFS...")
    
    tf_df = spark.read \
        .option("delimiter", "\t") \
        .option("header", "false") \
        .csv(f"{HDFS_PATH}/index/*") \
        .select(col("_c0"), 
                col("_c1").cast("bigint")
        ) \
        .toDF("term", "total_term_freq")
    
    df_df = spark.read \
        .option("delimiter", "\t") \
        .option("header", "false") \
        .csv(f"{HDFS_PATH}/stats/df/*") \
        .select(col("_c0"), 
                col("_c1").cast("int")
        ) \
        .toDF("term", "document_freq")
    
    joined_df = tf_df.join(df_df, on="term", how="inner")
    
    count = joined_df.count()
    logger.info(f"Read {count} terms from HDFS")
    
    # Write to Cassandra
    joined_df.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .options(table="terms", keyspace=KEYSPACE) \
        .save()
    
    logger.info(f"Loaded {count} terms to Cassandra")
    return count

def load_inverted_index(spark):
    logger.info("Loading inverted index from HDFS...")
    
    # Read index files - keep pairs as array
    index_df = spark.read \
        .text(f"{HDFS_PATH}/index/*") \
        .select(
            split(col("value"), "\t").alias("parts")
        ) \
        .select(
            col("parts")[0].alias("term"),
            slice(col("parts"), 3, size(col("parts"))).alias("doc_tf_pair_list")
        )
    
    # Parse term_frequency from index files - explode the array directly
    tf_df = index_df \
        .select(
            col("term"),
            explode(col("doc_tf_pair_list")).alias("doc_tf_pair")
        ) \
        .filter(col("doc_tf_pair") != "") \
        .select(
            col("term"),
            split(col("doc_tf_pair"), ":").getItem(0).cast("int").alias("doc_id"),
            split(col("doc_tf_pair"), ":").getItem(1).cast("int").alias("term_frequency")
        )
    
    count = tf_df.count()
    logger.info(f"Processed {count} inverted index entries")
    
    # Write to Cassandra
    tf_df.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .options(table="inverted_index", keyspace=KEYSPACE) \
        .save()
    
    logger.info(f"Loaded {count} inverted index entries to Cassandra")
    return count


def verify_data(spark):
    """Verify data was loaded correctly"""
    logger.info("Verifying data in Cassandra...")
    
    # Read counts from Cassandra
    docs_df = spark.read \
        .format("org.apache.spark.sql.cassandra") \
        .options(table="docs", keyspace=KEYSPACE) \
        .load()
    
    terms_df = spark.read \
        .format("org.apache.spark.sql.cassandra") \
        .options(table="terms", keyspace=KEYSPACE) \
        .load()
    
    inv_df = spark.read \
        .format("org.apache.spark.sql.cassandra") \
        .options(table="inverted_index", keyspace=KEYSPACE) \
        .load()
    
    logger.info(f"Docs count: {docs_df.count()}")
    logger.info(f"Terms count: {terms_df.count()}")
    logger.info(f"Inverted index count: {inv_df.count()}")
    
    # Show samples
    logger.info("Sample documents:")
    docs_df.show(5)
    
    logger.info("Sample terms:")
    terms_df.show(5)
    
    logger.info("Sample inverted index entries:")
    inv_df.show(5)

def create_schema_from_spark(spark):
    """Create Cassandra schema using direct Cassandra connector"""
    
    logger.info("Creating Cassandra schema via direct connector...")
    
    try:
        # Get the Cassandra connector
        connector = spark.sparkContext._jvm.com.datastax.spark.connector.cql.CassandraConnector.apply(
            spark.sparkContext._jsc.sc()
        )
        
        # Open session
        session = connector.openSession()
        
        # CQL statements
        cql_statements = [
            "CREATE KEYSPACE IF NOT EXISTS search_index WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            """
            CREATE TABLE IF NOT EXISTS search_index.docs (
                doc_id INT PRIMARY KEY,
                doc_title TEXT,
                doc_length INT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS search_index.terms (
                term TEXT PRIMARY KEY,
                total_term_freq BIGINT,
                document_freq INT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS search_index.inverted_index (
                term TEXT,
                doc_id INT,
                term_frequency INT,
                PRIMARY KEY (term, doc_id)
            )
            """
        ]
        
        # Execute each statement
        for i, cql in enumerate(cql_statements, 1):
            try:
                logger.info(f"Executing statement {i}/{len(cql_statements)}")
                session.execute(cql)
                logger.info(f"✓ Statement {i} executed successfully")
            except Exception as e:
                logger.error(f"Failed to execute statement {i}: {e}")
                logger.error(f"CQL: {cql[:100]}...")
                raise
        
        session.close()
        logger.info("✓ Schema created successfully via direct connector")
        
    except Exception as e:
        logger.error(f"Failed to create schema: {e}")
        raise


def main():
    """Main execution"""
    
    spark = create_spark_session()
    create_schema_from_spark(spark)
    
    try:
        logger.info("=" * 60)
        logger.info("Starting HDFS to Cassandra load with Spark")
        logger.info("=" * 60)
        
        # Load data in order (docs first due to foreign keys conceptually)
        docs_count = load_docs(spark)
        logger.info(f"✓ Loaded {docs_count} documents")
        
        terms_count = load_terms(spark)
        logger.info(f"✓ Loaded {terms_count} terms")
        
        inv_count = load_inverted_index(spark)
        logger.info(f"✓ Loaded {inv_count} inverted index entries")  
        
        verify_data(spark)
        
        logger.info("=" * 60)
        logger.info("Data loading completed successfully!")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"Data loading failed: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()