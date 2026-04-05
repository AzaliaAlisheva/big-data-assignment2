#!/usr/bin/env python3
import sys
import sys
import re
import math
import os
from pyspark.sql import SparkSession

KEYSPACE = os.environ.get('KEYSPACE', 'search_index')

def create_spark_session():
    """Create Spark session with Cassandra connector configuration"""
    return SparkSession.builder \
        .appName(f"BM25_Search") \
        .getOrCreate()


def preprocess_query(query):
    query = re.sub(r'[^\w\s]|_', ' ', query)
    
    terms = [term.strip().lower() for term in query.split() if term.strip()]
    
    return terms
    

def compute_document_bm25(doc_id, terms_freqs, doc_freq_dict, total_docs, 
                          avg_doc_length, docs_dict, k1 = 1, b = 0.75):
    """
    Compute total BM25 score for a document across all query terms
    """
    total_score = 0.0
    doc_info = docs_dict.get(doc_id)
    
    if not doc_info:
        return (doc_id, 0.0, "Unknown")
    
    doc_length = doc_info['length']
    title = doc_info['title']
    
    for term, term_freq in terms_freqs:
        doc_freq = doc_freq_dict.get(term, 0)
        
        if doc_freq > 0:
            # Calculate BM25 for this term
            idf = math.log(total_docs / doc_freq)
            doc_length_norm = doc_length / avg_doc_length
            
            tf_component = (term_freq * (k1 + 1)) / (term_freq + k1 * (1 - b + b * doc_length_norm))
            term_score = idf * tf_component
            total_score += term_score
    
    return (doc_id, total_score, title)


def main():
    query = ' '.join(sys.argv[1:])
    
    if not query:
        print("Error: Empty query provided", file=sys.stderr)
        sys.exit(1)
    
    query_terms = preprocess_query(query)
    
    if not query_terms:
        print("Error: No valid terms in query after preprocessing", file=sys.stderr)
        sys.exit(1)

     # Create Spark session
    spark = create_spark_session()
    sc = spark.sparkContext
    
    # 1. Load document metadata from Cassandra
    print("Loading document metadata...", file=sys.stderr)
    docs_df = spark.read.format("org.apache.spark.sql.cassandra") \
        .options(table="docs", keyspace=KEYSPACE) \
        .load()
    
    docs_rdd = docs_df.rdd.map(lambda row: (
        row.doc_id,
        {
            'length': row.doc_length,
            'title': row.doc_title
        }
    ))
    
    # 2. Load term frequency index for query terms only
    print(f"Loading term frequencies for {len(query_terms)} terms...", file=sys.stderr)
    
    # Create RDD of term frequencies for query terms
    term_freq_rdd = None
    for term in query_terms:
        # Load term frequencies for each query term from Cassandra
        tf_df = spark.read.format("org.apache.spark.sql.cassandra") \
            .options(table="inverted_index", keyspace=KEYSPACE) \
            .load() \
            .filter(f"term = '{term}'")
        
        if tf_df.count() > 0:
            term_rdd = tf_df.rdd.map(lambda row: (term, row.doc_id, row.term_frequency))
            if term_freq_rdd is None:
                term_freq_rdd = term_rdd
            else:
                term_freq_rdd = term_freq_rdd.union(term_rdd)
    
    if term_freq_rdd is None:
        print("No matching documents found for any query term", file=sys.stderr)
        sys.exit(0)
    
    # 3. Load total term frequencies (document frequency) from Cassandra
    print("Loading document frequencies...", file=sys.stderr)
    terms_string = ','.join(f"'{term}'" for term in query_terms)
    doc_freq_df = spark.read.format("org.apache.spark.sql.cassandra") \
            .options(table="terms", keyspace=KEYSPACE) \
            .load() \
            .filter(f"term in ({terms_string})") \
            .select("term", "document_freq")
    
    doc_freq_rdd = doc_freq_df.rdd.map(lambda row: (row.term, row.document_freq))
    doc_freq_dict = dict(doc_freq_rdd.collect())
    
    # 4. Calculate statistics
    total_docs = docs_df.count()
    avg_doc_length = docs_df.selectExpr("avg(doc_length)").collect()[0][0]
    
    print(f"Total documents: {total_docs}", file=sys.stderr)
    print(f"Average document length: {avg_doc_length:.2f}", file=sys.stderr)
    
    # 5. Broadcast commonly used values for efficiency
    doc_freq_broadcast = sc.broadcast(doc_freq_dict)
    total_docs_broadcast = sc.broadcast(total_docs)
    avg_doc_length_broadcast = sc.broadcast(avg_doc_length)
    
    # 6. Create document lookup dictionary as broadcast
    docs_dict = docs_rdd.collectAsMap()
    docs_broadcast = sc.broadcast(docs_dict)
    
    # 7. Compute BM25 scores
    print("Computing BM25 scores...", file=sys.stderr)
    
    # Group term frequencies by document
    # First map to (doc_id, (term, term_freq))
    doc_term_rdd = term_freq_rdd.map(lambda x: (x[1], (x[0], x[2])))
    
    # Group by document
    doc_groups = doc_term_rdd.groupByKey()
    
    # Calculate BM25 score for each document
    bm25_scores = doc_groups.map(lambda x: compute_document_bm25(
        doc_id=x[0],
        terms_freqs=list(x[1]),
        doc_freq_dict=doc_freq_broadcast.value,
        total_docs=total_docs_broadcast.value,
        avg_doc_length=avg_doc_length_broadcast.value,
        docs_dict=docs_broadcast.value
    ))
    
    # 8. Get top 10 documents
    top_10 = bm25_scores.sortBy(lambda x: x[1], ascending=False).take(10)
    
    # 9. Display results
    print("\n" + "="*80)
    print(f"TOP 10 RESULTS FOR: {query}")
    print("="*80)
    
    for i, (doc_id, score, title) in enumerate(top_10, 1):
        print(f"{i:2d}. Score: {score:.4f} | Doc ID: {doc_id} | Title: {title}")
    
    print("="*80)
    
    # Optional: Show more details for debugging
    print(f"\nQuery terms processed: {', '.join(query_terms)}", file=sys.stderr)
    print(f"Documents with matches: {bm25_scores.count()}", file=sys.stderr)
    
    # Stop Spark session
    spark.stop()


if __name__ == "__main__":
    main()