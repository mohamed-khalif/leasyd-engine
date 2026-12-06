#!/usr/bin/env bash
# Removes everything the benchmark made, then checks nothing is left:
# the stack, the expiry role it keeps, and the data bucket's _engine/ prefix.
#   bench/teardown.sh
set -euo pipefail
REGION="${AWS_REGION:-us-east-1}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
DATA_BUCKET="${DATA_BUCKET:-obs-data-$ACCOUNT-$REGION}"
ROLE="obs-engine-bench-expiry-$REGION"

if aws cloudformation describe-stacks --region "$REGION" --stack-name obs-engine-bench >/dev/null 2>&1; then
  aws cloudformation delete-stack --region "$REGION" --stack-name obs-engine-bench
  aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name obs-engine-bench
fi
if aws iam get-role --role-name "$ROLE" >/dev/null 2>&1; then
  for p in $(aws iam list-role-policies --role-name "$ROLE" --query PolicyNames --output text); do
    aws iam delete-role-policy --role-name "$ROLE" --policy-name "$p"
  done
  for a in $(aws iam list-attached-role-policies --role-name "$ROLE" --query 'AttachedPolicies[].PolicyArn' --output text); do
    aws iam detach-role-policy --role-name "$ROLE" --policy-arn "$a"
  done
  aws iam delete-role --role-name "$ROLE"
fi
aws s3 rm "s3://$DATA_BUCKET/_engine/" --recursive --region "$REGION" --only-show-errors
# Log groups a late invocation re-created after the stack deleted them.
for g in $(aws logs describe-log-groups --region "$REGION" --log-group-name-prefix /aws/lambda/obs-engine- --query 'logGroups[].logGroupName' --output text); do
  aws logs delete-log-group --region "$REGION" --log-group-name "$g"
done

echo "Checking nothing is left:"
left=0
aws cloudformation describe-stacks --region "$REGION" --stack-name obs-engine-bench >/dev/null 2>&1 && { echo "  stack still there"; left=1; }
aws iam get-role --role-name "$ROLE" >/dev/null 2>&1 && { echo "  expiry role still there"; left=1; }
for f in obs-engine-worker obs-engine-query obs-engine-indexer obs-engine-expiry; do
  aws lambda get-function --region "$REGION" --function-name "$f" >/dev/null 2>&1 && { echo "  function $f still there"; left=1; }
done
aws iam get-role-policy --role-name "${QUERY_ROLE:-obs-query}" --policy-name obs-engine-bench >/dev/null 2>&1 \
  && { echo "  bench policy still on the query role"; left=1; }
for r in obs-engine-bench-expiry obs-engine-bench-warm; do
  aws events describe-rule --region "$REGION" --name "$r" >/dev/null 2>&1 && { echo "  rule $r still there"; left=1; }
done
[ -n "$(aws logs describe-log-groups --region "$REGION" --log-group-name-prefix /aws/lambda/obs-engine- --query 'logGroups[].logGroupName' --output text)" ] \
  && { echo "  log groups left"; left=1; }
n="$(aws s3api list-objects-v2 --bucket "$DATA_BUCKET" --prefix _engine/ --max-items 1 --query 'length(Contents || `[]`)' --output text --region "$REGION")"
[ "$n" != "0" ] && { echo "  objects left under _engine/"; left=1; }
[ "$left" = 0 ] && echo "  nothing left." || exit 1
