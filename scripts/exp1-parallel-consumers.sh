#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP1-$(date +%s)"
echo "=== Experiment 1: Parallel Consumer Processing (${RUN_TAG}) ==="

echo "--- 1. Scaling analytics-consumer to 3 replicas (matching 3 partitions) ---"
kubectl scale deployment/analytics-consumer -n "$NAMESPACE" --replicas=3
kubectl rollout status deployment/analytics-consumer -n "$NAMESPACE" --timeout=120s
sleep 5

echo "--- 2. Kafka Consumer Group partition assignment (before batch) ---"
kafka_describe_group "financial-analytics-group"

start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000

echo "--- 3. Producing 30 events across 6 accounts ---"
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/batch" \
  -H "Content-Type: application/json" \
  -d "{
    \"accounts\": [\"${RUN_TAG}-A1\", \"${RUN_TAG}-A2\", \"${RUN_TAG}-A3\", \"${RUN_TAG}-A4\", \"${RUN_TAG}-A5\", \"${RUN_TAG}-A6\"],
    \"events_per_account\": 5,
    \"delay_ms\": 0
  }" | "$PYTHON_BIN" -m json.tool | head -n 30

echo "--- 4. Waiting for all 30 events in PostgreSQL ---"
wait_for_sql_count "SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" 30 60

echo "--- 5. DB verification: processing distribution across pods & partitions ---"
psql_query "
SELECT pod_name, kafka_partition, COUNT(*) AS events_processed
FROM analytics_processed_events
WHERE account_id LIKE '${RUN_TAG}-%'
GROUP BY pod_name, kafka_partition
ORDER BY kafka_partition;
"

POD_COUNT=$(psql_scalar "SELECT COUNT(DISTINCT pod_name) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';")
echo "Distinct consumer pods that processed events: ${POD_COUNT}"
if [ "$POD_COUNT" -lt 2 ]; then
  echo "ERROR: Expected parallel processing across multiple pods, got ${POD_COUNT}" >&2
  exit 1
fi

echo "--- 6. Kafka Consumer Group offsets & lag after processing ---"
kafka_describe_group "financial-analytics-group"

echo "PASS: Experiment 1 verified parallel partition consumption across ${POD_COUNT} pods."
