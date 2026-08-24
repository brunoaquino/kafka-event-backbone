#!/usr/bin/env bash
# Publish the same OrderPlaced twice. fulfillment-consume should apply once.
set -euo pipefail

EVENT_ID="${EVENT_ID:-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:19092}"

orders-produce \
  --bootstrap "${BOOTSTRAP}" \
  --event-id "${EVENT_ID}" \
  --order-id ord-100 \
  --customer-id cust-9 \
  --sku SKU-42 \
  --quantity 1 \
  --unit-cents 2500

orders-produce \
  --bootstrap "${BOOTSTRAP}" \
  --event-id "${EVENT_ID}" \
  --order-id ord-100 \
  --customer-id cust-9 \
  --sku SKU-42 \
  --quantity 1 \
  --unit-cents 2500
