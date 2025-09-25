#!/usr/bin/env bash
set -euo pipefail

# Region (us-east-2 as requested)
export AWS_REGION=${AWS_REGION:-us-east-2}

STACK="hpc-rds-aurora-$1"   # env arg: dev|qa|prod
PARAM_JSON="params/$1-params.json"

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <dev|qa|prod> [deploy|teardown]"
  exit 1
fi

ACTION="${2:-deploy}"

if [[ "$ACTION" == "deploy" ]]; then
  aws cloudformation deploy     --region "$AWS_REGION"     --stack-name "$STACK"     --template-file rds-postgres-aurora.yml     --capabilities CAPABILITY_NAMED_IAM     --parameter-overrides $(jq -r '.[] | "\(.ParameterKey)=\(.ParameterValue)"' "$PARAM_JSON")
  echo "Deployed stack: $STACK in $AWS_REGION"
elif [[ "$ACTION" == "teardown" ]]; then
  ./teardown.sh "$STACK"
else
  echo "Unknown action: $ACTION"
  exit 2
fi
