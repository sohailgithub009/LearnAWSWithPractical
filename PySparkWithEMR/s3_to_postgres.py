# s3_to_postgres.py
# Minimal PySpark job: read up to N files from S3 (CSV), append into Aurora PostgreSQL table via JDBC.
# Usage:
#   spark-submit s3_to_postgres.py s3://<bucket>/inbound 10 <jdbc_url> <db_user> <db_pass> <table_name> [header=true|false]
#
# Example JDBC URL:
#   jdbc:postgresql://your-aurora-endpoint:5432/appdb
#
# NOTE: You must provide the PostgreSQL JDBC driver jar via --jars when submitting.

import sys
from urllib.parse import urlparse
from pyspark.sql import SparkSession

if len(sys.argv) < 7:
    print("Usage: s3_to_postgres.py <s3_prefix> <max_files> <jdbc_url> <db_user> <db_pass> <table> [header=true|false]")
    sys.exit(2)

s3_prefix = sys.argv[1].rstrip("/")
max_files = int(sys.argv[2])
jdbc_url = sys.argv[3]
db_user = sys.argv[4]
db_pass = sys.argv[5]
table = sys.argv[6]
header = "true"
if len(sys.argv) > 7:
    header = sys.argv[7]

spark = SparkSession.builder.appName("s3-to-aurora").getOrCreate()

# List files under the prefix using Hadoop FS APIs (works inside EMR)
sc = spark.sparkContext
hadoop_conf = sc._jsc.hadoopConfiguration()
path = sc._jvm.org.apache.hadoop.fs.Path(s3_prefix)
fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
files = []

itr = fs.listFiles(path, True)
count = 0
while itr.hasNext() and count < max_files:
    f = itr.next().getPath().toString()
    # Only CSV in this example
    if f.lower().endswith(".csv"):
        files.append(f)
        count += 1

if not files:
    print("No files found to ingest under", s3_prefix)
    sys.exit(0)

print("Ingesting files:", files)

df = None
for f in files:
    this_df = spark.read.option("header", header).csv(f)
    df = this_df if df is None else df.unionByName(this_df, allowMissingColumns=True)

# Simple write with append; for idempotency use merge-on-read tables or dedupe keys.
(df.write
   .format("jdbc")
   .option("url", jdbc_url)
   .option("driver", "org.postgresql.Driver")
   .option("dbtable", table)
   .option("user", db_user)
   .option("password", db_pass)
   .mode("append")
   .save()
)

print("Ingestion complete")
spark.stop()
