#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP2-$(date +%s)"
echo "=== Experiment 2: Consumer Pod Failure & Rebalancing (${RUN_TAG}) ==="

echo "--- 1. Ensuring 3 analytics-consumer replicas are running ---"
kubectl scale deployment/analytics-consumer -n "$NAMESPACE" --replicas=3
kubectl rollout status deployment/analytics-consumer -n "$NAMESPACE" --timeout=120s
sleep 4

start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000

echo "--- 2. Starting background stream of 40 events across 6 accounts (10s duration) ---"
BATCH_OUT=$(mktemp)
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/batch" \
  -H "Content-Type: application/json" \
  -d "{
    \"accounts\": [\"${RUN_TAG}-A1\", \"${RUN_TAG}-A2\", \"${RUN_TAG}-A3\", \"${RUN_TAG}-A4\", \"${RUN_TAG}-A5\", \"${RUN_TAG}-A6\"],
    \"events_per_account\": 7,
    \"delay_ms\": 200
  }" > "${BATCH_OUT}" &
PROD_PID=$!

sleep 3
VICTIM_POD=$(kubectl get pods -n "$NAMESPACE" -l app=analytics-consumer -o jsonpath='{.items[0].metadata.name}')
echo "--- 3. Deleting consumer pod mid-processing: ${VICTIM_POD} ---"
kubectl delete pod "${VICTIM_POD}" -n "$NAMESPACE" --wait=false

echo "--- 4. Waiting for producer stream and Kubernetes pod recovery ---"
wait "${PROD_PID}"
kubectl rollout status deployment/analytics-consumer -n "$NAMESPACE" --timeout=120s
wait_for_sql_count "SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" 42 60

echo "--- 5. DB verification: all 42 events persisted with zero loss ---"
psql_query "
SELECT pod_name, kafka_partition, COUNT(*) AS processed
FROM analytics_processed_events
WHERE account_id LIKE '${RUN_TAG}-%'
GROUP BY pod_name, kafka_partition
ORDER BY kafka_partition, pod_name;
"

TOTAL=$(psql_scalar "SELECT COUNT(DISTINCT event_id) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';")
echo "Total unique events persisted: ${TOTAL} / 42"
if [ "$TOTAL" -ne 42 ]; then
  echo "ERROR: Event loss or mismatch detected (${TOTAL} != 42)" >&2
  exit 1
fi

echo "--- 6. Kafka Consumer Group state after rebalance ---"
kafka_describe_group "financial-analytics-group"

echo "--- 7. Rebalance log evidence from surviving consumer pods ---"
for pod in $(kubectl get pods -n "$NAMESPACE" -l app=analytics-consumer -o jsonpath='{.items[*].metadata.name}'); do
  echo "Logs from ${pod}:"
  kubectl logs -n "$NAMESPACE" "$pod" --tail=20 | grep -E "assigned|revoked|rebalance" || true
done

rm -f "${BATCH_OUT}"
echo "PASS: Experiment 2 verified pod failure recovery, rebalance, and zero message loss."
