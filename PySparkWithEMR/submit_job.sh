#!/usr/bin/env bash
set -euo pipefail
# submit_job.sh: Submit the example PySpark job to EMR Serverless

APP_ID="${APP_ID:-$(aws emr-serverless list-applications --query "applications[?name=='dev-spark'].id | [0]" --output text)}"
ROLE_ARN="${ROLE_ARN:?Set ROLE_ARN to the EmrServerlessJobRole ARN}"
S3_BUCKET="${S3_BUCKET:?Set S3_BUCKET to your ingest bucket name}"
AURORA_JDBC="${AURORA_JDBC:?jdbc:postgresql://<aurora-endpoint>:5432/appdb}"
DB_USER="${DB_USER:-postgres}"
DB_PASS="${DB_PASS:?Set DB_PASS to your DB password}"
DB_TABLE="${DB_TABLE:-ingest_table}"
REGION="${AWS_REGION:-us-east-2}"

# Upload artifacts
aws s3 cp s3_to_postgres.py "s3://${S3_BUCKET}/artifacts/s3_to_postgres.py"
# Upload PostgreSQL JDBC jar to S3 beforehand and reference it below (adjust the key/path)
JDBC_JAR_S3="s3://${S3_BUCKET}/artifacts/postgresql-42.7.3.jar"

aws emr-serverless start-job-run \
  --region "$REGION" \
  --application-id "$APP_ID" \
  --execution-role-arn "$ROLE_ARN" \
  --name "ingest-10-files" \
  --job-driver '{
    "sparkSubmit": {
      "entryPoint": "s3://'${S3_BUCKET}/artifacts/s3_to_postgres.py",
      "entryPointArguments": ["s3://'${S3_BUCKET}/inbound", "10", "'${AURORA_JDBC}'", "'${DB_USER}'", "'${DB_PASS}'", "'${DB_TABLE}'"],
      "sparkSubmitParameters": "--jars '${JDBC_JAR_S3}' --conf spark.executor.cores=2 --conf spark.executor.memory=2G --conf spark.executor.instances=2"
    }
  }' \
  --configuration-overrides '{
    "monitoringConfiguration": {
      "s3MonitoringConfiguration": {"logUri": "s3://'${S3_BUCKET}/logs/"}
    },
    "networkConfiguration": {
      "subnetIds": [],
      "securityGroupIds": []
    }
  }'
