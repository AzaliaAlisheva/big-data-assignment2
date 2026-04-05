from pathvalidate import sanitize_filename
from pyspark.sql import SparkSession
import os
import re


spark = SparkSession.builder \
    .appName('data preparation') \
    .master("local") \
    .config("spark.sql.parquet.enableVectorizedReader", "true") \
    .getOrCreate()

df = spark.read.parquet("/q.parquet")
n = 100
df = df.select(['id', 'title', 'text']).sample(fraction=100 * n / df.count(), seed=0).limit(n)

os.makedirs('data', exist_ok=True)

def safe_title(title):
    title = sanitize_filename(title)
    title = re.sub(r'[^\w\s\-\(\)\&\']', '', title)
    return title

def create_doc(row):
    filename = "data/" + safe_title(str(row['id']) + "_" + row['title']).replace(" ", "_") + ".txt"
    with open(filename, "w") as f:
        f.write(row['text'])


df.foreach(create_doc)


def process_document(file_content_tuple):
    filename, content = file_content_tuple

    filename = os.path.basename(filename)

    content = content.strip()

    filename_without_ext = filename.replace('.txt', '')
    
    parts = filename_without_ext.split('_', 1)
    
    if len(parts) == 2:
        doc_id = parts[0]
        title = parts[1].replace("_", " ")
    else:
        raise ValueError("No underscore in filename")
    
    return f"{doc_id}\t{title}\t{content}"

absolute_data_path = os.path.abspath('data')
documents_rdd = spark.sparkContext.wholeTextFiles(f"file://{absolute_data_path}")
processed_rdd = documents_rdd.map(process_document)

processed_rdd.repartition(1).saveAsTextFile("/input/data")

# df.write.csv("/input/data", sep = "\t")