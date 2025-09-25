#!/usr/bin/env python3
# Minimal PySpark job for EMR Serverless:
# - Reads up to N files (default 10) from an S3 prefix (CSV or JSON)
# - Adds audit columns
# - Writes into Aurora PostgreSQL via JDBC
#
# Usage example (arguments are passed by start-job-run in the instructions):
#   --input s3://<bucket>/in/ --jdbc-url jdbc:postgresql://HOST:PORT/appdb --db-user postgres --db-pass DevPassw0rd!
# Optional:
#   --table landing_data --format csv|json --limit 10 --infer-schema true|false

import argparse
import sys
import time
from urllib.parse import urlparse

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, input_file_name, lit

# We use boto3 to list specific files; EMR Serverless base images include boto3.
import boto3


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument('--input', required=True, help='S3 prefix containing files, e.g., s3://bucket/in/')
    p.add_argument('--jdbc-url', required=True, help='JDBC URL to Aurora PostgreSQL')
    p.add_argument('--db-user', required=True, help='Database user')
    p.add_argument('--db-pass', required=True, help='Database password')
    p.add_argument('--table', default='landing_data', help='Target table name in Postgres')
    p.add_argument('--format', default='csv', choices=['csv', 'json'], help='Input file format')
    p.add_argument('--limit', type=int, default=10, help='Max number of files to ingest')
    p.add_argument('--infer-schema', dest='infer_schema', default='true', choices=['true','false'],
                   help='For CSV: use schema inference (true/false)')
    return p.parse_args()


def s3_list_objects(prefix: str, limit: int, suffixes=('.csv', '.json')):
    """List up to `limit` object keys under an S3 prefix, filtered by suffix."""
    u = urlparse(prefix)
    if u.scheme != 's3':
        raise ValueError(f'--input must be s3://..., got: {prefix}')
    bucket = u.netloc
    key_prefix = u.path.lstrip('/')
    s3 = boto3.client('s3')
    keys = []
    kwargs = dict(Bucket=bucket, Prefix=key_prefix)
    while True:
        resp = s3.list_objects_v2(**kwargs)
        for obj in resp.get('Contents', []):
            k = obj['Key']
            if suffixes and not any(k.lower().endswith(s) for s in suffixes):
                continue
            if k.endswith('/'):
                continue
            keys.append(k)
            if len(keys) >= limit:
                return bucket, keys
        if resp.get('IsTruncated'):
            kwargs['ContinuationToken'] = resp['NextContinuationToken']
        else:
            break
    return bucket, keys


def read_files(spark: SparkSession, bucket: str, keys, fmt: str, infer_schema: bool) -> DataFrame:
    # Build s3 URIs for selected keys
    uris = [f's3://{bucket}/{k}' for k in keys]
    if not uris:
        raise RuntimeError('No matching files to read.')
    reader = spark.read
    if fmt == 'csv':
        reader = reader.option('header', True)
        if infer_schema:
            reader = reader.option('inferSchema', True)
    # Read in a single shot; Spark can expand multiple URIs
    df = reader.format(fmt).load(uris)
    # Add lineage/audit columns
    df = df.withColumn('source_uri', input_file_name())            .withColumn('ingestion_ts_utc', current_timestamp())            .withColumn('batch_id', lit(int(time.time())))
    return df


def write_jdbc(df: DataFrame, jdbc_url: str, table: str, user: str, password: str):
    # Try append; if the table does not exist, fallback to overwrite (creates table)
    options = {
        'url': jdbc_url,
        'dbtable': table,
        'user': user,
        'password': password,
        'driver': 'org.postgresql.Driver'
    }
    try:
        df.write.format('jdbc').options(**options).mode('append').save()
    except Exception as e:
        # Fallback to create the table (overwrite) then append (idempotent-ish for demo)
        print(f'[WARN] Append failed (table missing?). Trying overwrite to create table. Error: {e}', file=sys.stderr)
        df.limit(0).write.format('jdbc').options(**options).mode('overwrite').save()
        df.write.format('jdbc').options(**options).mode('append').save()


def main():
    args = parse_args()
    infer_schema = args.infer_schema.lower() == 'true'

    spark = (SparkSession.builder.appName('dev-ingest-10-files')
             # Conservative defaults for the tiny demo; EMR Serverless sizing is set at job submit
             .config('spark.sql.session.timeZone', 'UTC')
             .getOrCreate())

    bucket, keys = s3_list_objects(args.input, args.limit,
                                   suffixes=('.csv', '.json') if args.format in ('csv', 'json') else None)
    print(f'[INFO] Selected {len(keys)} object(s):')
    for k in keys: print('  -', k)

    df = read_files(spark, bucket, keys, args.format, infer_schema)
    print(f'[INFO] Read {df.count()} row(s). Writing to {args.table}...')
    write_jdbc(df, args.jdbc_url, args.table, args.db_user, args.db_pass)
    print('[INFO] Done.')

    spark.stop()


if __name__ == '__main__':
    main()