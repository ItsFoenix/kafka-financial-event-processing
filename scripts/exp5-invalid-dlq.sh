#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP5-$(date +%s)"
INVALID_ACC="${RUN_TAG}-BAD"
VALID_ACC="${RUN_TAG}-GOOD"

echo "=== Experiment 5: Invalid Event Handling, DLQ Routing & Recovery (${RUN_TAG}) ==="
start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000
start_port_forward "analytics-consumer" ${ANALYTICS_PORT} 8000

echo "--- 1. Sending malformed JSON, negative amount, and transient-exhaustion events ---"
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/invalid" \
  -H "Content-Type: application/json" \
  -d "{\"mode\": \"malformed_json\", \"account_id\": \"${INVALID_ACC}\"}" | "$PYTHON_BIN" -m json.tool

curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/invalid" \
  -H "Content-Type: application/json" \
  -d "{\"mode\": \"negative_amount\", \"account_id\": \"${INVALID_ACC}\", \"sequence_number\": 1}" | "$PYTHON_BIN" -m json.tool

curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/invalid" \
  -H "Content-Type: application/json" \
  -d "{\"mode\": \"transient_fail_exhaust\", \"account_id\": \"${RUN_TAG}-RETRY\", \"sequence_number\": 1}" | "$PYTHON_BIN" -m json.tool

echo "--- 2. Sending a valid event right after invalid events to prove no blocking/crash ---"
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events" \
  -H "Content-Type: application/json" \
  -d "{\"account_id\": \"${VALID_ACC}\", \"event_type\": \"deposit\", \"amount\": \"100.00\", \"sequence_number\": 1}" | "$PYTHON_BIN" -m json.tool

wait_for_sql_count "SELECT COUNT(*) FROM account_balances WHERE account_id = '${VALID_ACC}';" 1 30
wait_for_sql_count "SELECT COUNT(*) FROM dlq_records WHERE message_key = '${INVALID_ACC}' AND consumer_group = 'financial-analytics-group';" 2 30

echo "--- 3. Inspecting Kafka DLQ topic (financial-transactions-dlq) ---"
kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic financial-transactions-dlq \
  --from-beginning \
  --timeout-ms 4000 | tail -n 6 || true

echo "--- 4. Inspecting DLQ records in DB & finding negative_amount DLQ ID for recovery ---"
psql_query "
SELECT dlq_id, consumer_group, message_key, error_type, retry_count, status
FROM dlq_records
WHERE message_key LIKE '${RUN_TAG}%'
ORDER BY id DESC;
"

DLQ_ID=$(psql_scalar "
SELECT dlq_id FROM dlq_records
WHERE message_key = '${INVALID_ACC}'
  AND consumer_group = 'financial-analytics-group'
  AND error_type = 'NonRetryableValidationError'
  AND raw_payload LIKE '%-500.00%'
ORDER BY id DESC LIMIT 1;
")

echo "--- 5. Recovering DLQ record ${DLQ_ID} with corrected amount=500.00 ---"
RECOVER_PAYLOAD=$(curl -fsS "http://127.0.0.1:${ANALYTICS_PORT}/dlq?limit=20" | "$PYTHON_BIN" -c "
import sys, json
data = json.load(sys.stdin)
rec = next(r for r in data['records'] if r['dlq_id'] == '${DLQ_ID}')
payload = json.loads(rec['raw_payload'])
payload['amount'] = '500.00'
print(json.dumps({'corrected_payload': payload}))
" | tr -d '\r')

curl -fsS -X POST "http://127.0.0.1:${ANALYTICS_PORT}/dlq/${DLQ_ID}/recover" \
  -H "Content-Type: application/json" \
  -d "$RECOVER_PAYLOAD" | "$PYTHON_BIN" -m json.tool

wait_for_sql_count "SELECT COUNT(*) FROM account_balances WHERE account_id = '${INVALID_ACC}' AND balance = 500.00;" 1 30

echo "--- 6. Verifying recovered balance & DLQ status in PostgreSQL ---"
psql_query "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id IN ('${VALID_ACC}', '${INVALID_ACC}');"
psql_query "SELECT dlq_id, status, recovered_event_id, recovered_at FROM dlq_records WHERE dlq_id = '${DLQ_ID}';"

echo "PASS: Experiment 5 verified DLQ isolation, continued processing, Kafka DLQ inspection, and recovery."
