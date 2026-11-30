#!/usr/bin/env bash
# Pipeline failure alerts: Glue job FAILED / TIMEOUT / ERROR  ->  EventBridge  ->  SNS  ->  email
# Prerequisite: SNS topic "healthcare-pipeline-alerts" (Standard) with a CONFIRMED email subscription.
set -euo pipefail

REGION=us-east-2
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
TOPIC_ARN="arn:aws:sns:${REGION}:${ACCOUNT_ID}:healthcare-pipeline-alerts"

# 1. Rule: match any Glue job that fails, times out or errors
aws events put-rule --name healthcare-glue-job-failed --event-pattern \
  '{"source":["aws.glue"],"detail-type":["Glue Job State Change"],"detail":{"state":["FAILED","TIMEOUT","ERROR"]}}'

# 2. Target: send matching events to the SNS topic
aws events put-targets --rule healthcare-glue-job-failed \
  --targets "Id"="sns-alert","Arn"="${TOPIC_ARN}"

# 3. Allow EventBridge to publish to the topic
aws sns set-topic-attributes --topic-arn "${TOPIC_ARN}" --attribute-name Policy --attribute-value \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"AllowEventBridge\",\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"events.amazonaws.com\"},\"Action\":\"sns:Publish\",\"Resource\":\"${TOPIC_ARN}\"}]}"

echo "Alerts configured. Test by running a Glue job that raises an exception."
