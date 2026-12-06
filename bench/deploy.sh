#!/usr/bin/env bash
# Deploys the benchmark stack (bench/stack.yaml): builds the three Lambdas for ARM, uploads them under
# the data bucket's _engine/ prefix, and deploys with an expiry (default: 24 hours from now).
#   bench/deploy.sh [HOURS]
# Uses the current AWS credentials and region (AWS_REGION, default us-east-1). Names follow the
# current engine's stacks; override with DATA_BUCKET, QUERY_ROLE, TENANT_READER_ROLE, LOOKUP_FUNCTION.
set -euo pipefail
cd "$(dirname "$0")/.."
HOURS="${1:-24}"
REGION="${AWS_REGION:-us-east-1}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
DATA_BUCKET="${DATA_BUCKET:-obs-data-$ACCOUNT-$REGION}"
QUERY_ROLE="${QUERY_ROLE:-obs-query}"
TENANT_READER_ROLE="${TENANT_READER_ROLE:-arn:aws:iam::$ACCOUNT:role/obs-tenant-reader}"
LOOKUP_FUNCTION="${LOOKUP_FUNCTION:-obs-index-lookup}"
EXPIRES="$(date -u -d "+$HOURS hours" +%Y-%m-%dT%H:%M:%S)"
EXPIRY_CRON="$(date -u -d "+$HOURS hours" "+cron(%-M %-H %-d %-m ? %Y)")"
TARGET=aarch64-unknown-linux-gnu

if [ -z "${SKIP_BUILD:-}" ]; then
  cargo zigbuild --profile lambda --target "$TARGET.2.34" -p leasyd-lambda --bins
fi
rm -rf bench/build
for pair in worker:query-worker coordinator:query-coordinator indexer:query-indexer; do
  dir="bench/build/${pair%%:*}"
  mkdir -p "$dir"
  cp "target/$TARGET/lambda/${pair##*:}" "$dir/bootstrap"
done

aws cloudformation package --region "$REGION" --template-file bench/stack.yaml \
  --s3-bucket "$DATA_BUCKET" --s3-prefix _engine/artifacts --output-template-file bench/build/packaged.yaml
aws cloudformation deploy --region "$REGION" --stack-name obs-engine-bench \
  --template-file bench/build/packaged.yaml --capabilities CAPABILITY_NAMED_IAM \
  --tags project=obs purpose=engine-bench "expires=$EXPIRES" \
  --parameter-overrides "DataBucket=$DATA_BUCKET" "QueryRoleName=$QUERY_ROLE" \
    "TenantReaderRoleArn=$TENANT_READER_ROLE" "LookupFunction=$LOOKUP_FUNCTION" "ExpiresAt=$EXPIRES" "ExpiryCron=$EXPIRY_CRON"
echo "Deployed obs-engine-bench; it deletes itself at $EXPIRES UTC (bench/teardown.sh removes it sooner)."
