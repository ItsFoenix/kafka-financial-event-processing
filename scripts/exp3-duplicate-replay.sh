#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP3-$(date +%s)"
ACCOUNT_ID="${RUN_TAG}-ACC1"
EVENT_ID="$("$PYTHON_BIN" -c 'import uuid; print(uuid.uuid4())' | tr -d '\r')"
TX_ID="$("$PYTHON_BIN" -c 'import uuid; print(uuid.uuid4())' | tr -d '\r')"

echo "=== Experiment 3: Repeated Event / Replay Idempotency (${RUN_TAG}) ==="
start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000

echo "--- 1. Publishing initial deposit event (\$250.00) with event_id=${EVENT_ID} ---"
RESP1=$(curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events" \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"${EVENT_ID}\",
    \"transaction_id\": \"${TX_ID}\",
    \"account_id\": \"${ACCOUNT_ID}\",
    \"event_type\": \"deposit\",
    \"amount\": \"250.00\",
    \"sequence_number\": 1
  }")
echo "$RESP1" | "$PYTHON_BIN" -m json.tool

wait_for_sql_count "SELECT COUNT(*) FROM analytics_processed_events WHERE event_id = '${EVENT_ID}';" 1 30
wait_for_sql_count "SELECT COUNT(*) FROM fraud_processed_events WHERE event_id = '${EVENT_ID}';" 1 30

echo "--- 2. DB state BEFORE replay ---"
psql_query "SELECT account_id, balance, total_deposits, tx_count FROM account_balances WHERE account_id = '${ACCOUNT_ID}';"
psql_query "SELECT COUNT(*) AS audit_rows FROM transaction_audit_log WHERE event_id = '${EVENT_ID}';"

EVENT_JSON=$(echo "$RESP1" | "$PYTHON_BIN" -c "import sys, json; print(json.dumps(json.load(sys.stdin)['event']))" | tr -d '\r')

echo "--- 3. Replaying EXACT SAME event_id=${EVENT_ID} via /events/duplicate ---"
RESP2=$(curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/duplicate" \
  -H "Content-Type: application/json" \
  -d "$EVENT_JSON")
echo "$RESP2" | "$PYTHON_BIN" -m json.tool

sleep 4

echo "--- 4. Kafka Consumer Group offsets (offset advanced past replayed message) ---"
kafka_describe_group "financial-analytics-group"
kafka_describe_group "fraud-detection-group"

echo "--- 5. DB state AFTER replay (must remain balance=250.00, tx_count=1) ---"
psql_query "SELECT account_id, balance, total_deposits, tx_count FROM account_balances WHERE account_id = '${ACCOUNT_ID}';"

BAL=$(psql_scalar "SELECT balance FROM account_balances WHERE account_id = '${ACCOUNT_ID}';")
TXC=$(psql_scalar "SELECT tx_count FROM account_balances WHERE account_id = '${ACCOUNT_ID}';")
if [ "$BAL" != "250.00" ] || [ "$TXC" != "1" ]; then
  echo "ERROR: Duplicate financial effect detected! balance=${BAL}, tx_count=${TXC}" >&2
  exit 1
fi

echo "--- 6. Deduplication log evidence ---"
kubectl logs -n "$NAMESPACE" deploy/analytics-consumer --tail=30 | grep "$EVENT_ID" || true

echo "PASS: Experiment 3 verified idempotent deduplication (balance=${BAL}, tx_count=${TXC})."
