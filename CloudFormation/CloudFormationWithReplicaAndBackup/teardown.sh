#!/usr/bin/env bash
set -euo pipefail
STACK="$1"
REGION="${AWS_REGION:-us-east-2}"

if [[ -z "${STACK:-}" ]]; then
  echo "Usage: $0 <stack-name>"
  exit 1
fi

# Try to empty Backup Vault(s) created by the stack so deletion succeeds
VAULTS=$(aws cloudformation describe-stack-resources --region "$REGION" --stack-name "$STACK"   --query "StackResources[?ResourceType=='AWS::Backup::BackupVault'].PhysicalResourceId" --output text || true)

for V in $VAULTS; do
  echo "Draining backup vault: $V"
  # delete recovery points (if any)
  RP_ARNs=$(aws backup list-recovery-points-by-backup-vault --region "$REGION" --backup-vault-name "$V"     --query "RecoveryPoints[].RecoveryPointArn" --output text || true)
  for R in $RP_ARNs; do
    aws backup delete-recovery-point --region "$REGION" --backup-vault-name "$V" --recovery-point-arn "$R" || true
  done
done

# Delete the stack (DB Instances have DeletionPolicy: Snapshot so snapshots will remain)
aws cloudformation delete-stack --region "$REGION" --stack-name "$STACK"
aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$STACK"
echo "Deleted stack: $STACK"
