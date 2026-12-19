#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP4-$(date +%s)"
echo "=== Experiment 4: Partition Key & Per-Account Ordering (${RUN_TAG}) ==="
start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000

echo "--- 1. Sending 10 ordered events each for 3 accounts (30 total) ---"
curl -fsS -X POST "http://127.0.0.1:${PRODUCER_PORT}/events/ordered-batch" \
  -H "Content-Type: application/json" \
  -d "{
    \"accounts\": [\"${RUN_TAG}-A\", \"${RUN_TAG}-B\", \"${RUN_TAG}-C\"],
    \"events_per_account\": 10,
    \"start_sequence\": 1
  }" | "$PYTHON_BIN" -c "
import sys, json
data = json.load(sys.stdin)
print('Published:', data['published_count'])
print('Account -> Partition map:', json.dumps(data['account_partitions'], indent=2))
"

wait_for_sql_count "SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" 30 60

echo "--- 2. Verifying single partition per account & strict sequence ordering in DB ---"
psql_query "
SELECT account_id,
       COUNT(DISTINCT kafka_partition) AS distinct_partitions,
       MIN(kafka_partition) AS partition_id,
       ARRAY_AGG(sequence_number ORDER BY kafka_offset ASC) AS seq_order_by_offset
FROM analytics_processed_events
WHERE account_id LIKE '${RUN_TAG}-%'
GROUP BY account_id
ORDER BY account_id;
"

INVERSIONS=$(psql_scalar "
WITH ordered AS (
  SELECT account_id,
         sequence_number,
         LAG(sequence_number) OVER (PARTITION BY account_id ORDER BY kafka_offset ASC) AS prev_seq
  FROM analytics_processed_events
  WHERE account_id LIKE '${RUN_TAG}-%'
)
SELECT COUNT(*) FROM ordered WHERE prev_seq IS NOT NULL AND sequence_number <= prev_seq;
")

MAX_PARTS=$(psql_scalar "
SELECT MAX(cnt) FROM (
  SELECT COUNT(DISTINCT kafka_partition) AS cnt
  FROM analytics_processed_events
  WHERE account_id LIKE '${RUN_TAG}-%'
  GROUP BY account_id
) t;
")

if [ "$INVERSIONS" -ne 0 ] || [ "$MAX_PARTS" -ne 1 ]; then
  echo "ERROR: Ordering or partitioning violated! inversions=${INVERSIONS}, max_partitions=${MAX_PARTS}" >&2
  exit 1
fi

echo "--- 3. Verifying Kafka topic partition offsets directly ---"
kafka_describe_topic "financial-transactions"

echo "PASS: Experiment 4 verified key-based single-partition routing and strict per-account ordering."
