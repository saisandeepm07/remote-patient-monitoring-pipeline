#!/usr/bin/env bash
# Stop everything that bills by the hour. S3 data, Glue jobs, crawlers and the catalog are kept.
aws firehose delete-delivery-stream --delivery-stream-name healthcare-vitals-to-s3 || true
aws kinesis delete-stream --stream-name healthcare-vitals || true

RUN_IDS=$(aws glue get-job-runs --job-name vitals_streaming_to_silver \
  --query "JobRuns[?JobRunState=='RUNNING'].Id" --output text)
if [ -n "${RUN_IDS}" ]; then
  aws glue batch-stop-job-run --job-name vitals_streaming_to_silver --job-run-ids ${RUN_IDS}
fi

echo "Kinesis streams:";  aws kinesis list-streams --query StreamNames
echo "Firehose streams:"; aws firehose list-delivery-streams --query DeliveryStreamNames
