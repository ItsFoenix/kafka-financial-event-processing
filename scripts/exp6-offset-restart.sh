#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP6-$(date +%s)"
echo "=== Experiment 6: Offset Restart & Replay Safety (${RUN_TAG}) ==="
start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000

echo "--- 1. Producing 5 baseline events so offsets are non-zero ---"
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/ordered-batch" \
  -H "Content-Type: application/json" \
  -d "{
    \"accounts\": [\"${RUN_TAG}-A1\", \"${RUN_TAG}-A2\"],
    \"events_per_account\": 3,
    \"start_sequence\": 1
  }" >/dev/null

wait_for_sql_count "SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" 6 30
sleep 2

echo "--- 2. Snapshot BEFORE offset reset (Kafka offsets + DB totals) ---"
kafka_describe_group "financial-analytics-group"
BEFORE_SUM=$(psql_scalar "SELECT COALESCE(SUM(balance), 0) FROM account_balances;")
BEFORE_CNT=$(psql_scalar "SELECT COUNT(*) FROM analytics_processed_events;")
echo "DB BEFORE: total_balance=${BEFORE_SUM}, processed_events=${BEFORE_CNT}"

echo "--- 3. Scaling down analytics-consumer to 0 replicas to safely reset offsets ---"
kubectl scale deployment/analytics-consumer -n "$NAMESPACE" --replicas=0
kubectl wait --for=delete pod -l app=analytics-consumer -n "$NAMESPACE" --timeout=60s || true
sleep 2

echo "--- 4. Resetting financial-analytics-group offsets back by 2 (or to earliest) ---"
kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group financial-analytics-group \
  --topic financial-transactions \
  --reset-offsets --shift-by -2 --execute || \
kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group financial-analytics-group \
  --topic financial-transactions \
  --reset-offsets --to-earliest --execute

echo "--- 5. Kafka offsets immediately after reset (note LAG > 0) ---"
kafka_describe_group "financial-analytics-group"

echo "--- 6. Restarting analytics-consumer (scaling back to 1 replica) ---"
kubectl scale deployment/analytics-consumer -n "$NAMESPACE" --replicas=1
kubectl rollout status deployment/analytics-consumer -n "$NAMESPACE" --timeout=120s
sleep 5

echo "--- 7. Snapshot AFTER replay (Kafka LAG=0 and DB totals unchanged) ---"
kafka_describe_group "financial-analytics-group"
AFTER_SUM=$(psql_scalar "SELECT COALESCE(SUM(balance), 0) FROM account_balances;")
AFTER_CNT=$(psql_scalar "SELECT COUNT(*) FROM analytics_processed_events;")
echo "DB AFTER:  total_balance=${AFTER_SUM}, processed_events=${AFTER_CNT}"

if [ "$BEFORE_SUM" != "$AFTER_SUM" ] || [ "$BEFORE_CNT" != "$AFTER_CNT" ]; then
  echo "ERROR: DB state changed during offset replay! BEFORE=(${BEFORE_SUM},${BEFORE_CNT}) AFTER=(${AFTER_SUM},${AFTER_CNT})" >&2
  exit 1
fi

echo "--- 8. Replay deduplication log evidence ---"
kubectl logs -n "$NAMESPACE" deploy/analytics-consumer --tail=30 | grep "deduplication_hit" || true

echo "PASS: Experiment 6 verified offset reset, replay, and zero duplicate DB impact."
