#!/bin/sh
# Creates the "S3" buckets in SeaweedFS and uploads the sample order files, like the order
# service dropping files into the landing bucket. Safe to re-run: sync only copies new files.
#   docker compose run --rm storage-init
set -eu
S3="aws --endpoint-url ${S3_ENDPOINT} s3"

echo "Waiting for SeaweedFS S3 at ${S3_ENDPOINT} ..."
i=0
until $S3 ls >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -gt 60 ]; then echo "SeaweedFS did not answer in 2 minutes"; exit 1; fi
  sleep 2
done

for b in shopstream-landing shopstream-lake; do
  if $S3 ls "s3://$b" >/dev/null 2>&1; then echo "bucket $b exists"; else $S3 mb "s3://$b"; fi
done

$S3 sync /seed/orders "s3://shopstream-landing/orders"
echo "Landing bucket now holds:"
$S3 ls --recursive "s3://shopstream-landing/orders" | awk '{print "  " $4 "  (" $3 " bytes)"}'
