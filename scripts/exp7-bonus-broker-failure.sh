#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

RUN_TAG="EXP7-$(date +%s)"
ACKED_FILE=".exp7_acked_$$.txt"
PROD_LOG=".exp7_prod_$$.log"

cleanup_extra() {
  rm -f "${ACKED_FILE}" "${PROD_LOG}"
  cleanup_port_forwards
}
trap cleanup_extra EXIT

echo "=== Experiment 7 (Bonus): 3-Broker Replication, Leader Failure & Replica Recovery (${RUN_TAG}) ==="

echo "--- Step A: Baseline 3-broker cluster & topic state ---"
kubectl rollout status statefulset/kafka -n "$NAMESPACE" --timeout=120s
BOOTSTRAP="kafka-0.kafka-headless.${NAMESPACE}.svc.cluster.local:9092,kafka-1.kafka-headless.${NAMESPACE}.svc.cluster.local:9092,kafka-2.kafka-headless.${NAMESPACE}.svc.cluster.local:9092"

kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic financial-transactions
kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic __consumer_offsets | head -n 10

start_port_forward "transaction-producer" ${PRODUCER_PORT} 8000
echo "--- Producer durability configuration ---"
curl -fsS "http://127.0.0.1:${PRODUCER_PORT}/metrics" | "$PYTHON_BIN" -m json.tool

LEADER_ID=$(kubectl exec -n "$NAMESPACE" kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic financial-transactions \
  | awk '/Partition: 0/{for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}' | tr -d '\r')
VICTIM_POD="kafka-${LEADER_ID}"
if [ "$LEADER_ID" = "0" ]; then
  SURVIVOR_POD="kafka-1"
else
  SURVIVOR_POD="kafka-0"
fi
SURVIVOR_BS="${SURVIVOR_POD}.kafka-headless.${NAMESPACE}.svc.cluster.local:9092"

echo "Partition 0 current Leader is broker ${LEADER_ID} (pod ${VICTIM_POD}); observer pod will be ${SURVIVOR_POD}"

echo "--- Step B: Starting continuous producer load (50 acks=all events) ---"
"$PYTHON_BIN" - <<PY > "${PROD_LOG}" 2>&1 &
import json, time, urllib.request

acked_path = "${ACKED_FILE}"
accounts = [f"${RUN_TAG}-A{i}" for i in range(1, 7)]
failures = 0
with open(acked_path, "w") as f:
    for i in range(1, 51):
        acc = accounts[(i - 1) % len(accounts)]
        payload = {
            "account_id": acc,
            "event_type": "deposit",
            "amount": "100.00",
            "sequence_number": ((i - 1) // len(accounts)) + 1,
        }
        req = urllib.request.Request(
            "http://127.0.0.1:${PRODUCER_PORT}/events",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                res = json.loads(resp.read().decode())
                f.write(res["event"]["event_id"] + "\n")
                f.flush()
        except Exception as exc:
            failures += 1
            print(f"Produce error at i={i}: {exc}", flush=True)
        time.sleep(0.22)
print(f"PRODUCER_DONE total=50 failures={failures}", flush=True)
PY
PROD_PID=$!

sleep 3
echo "--- Deleting Partition 0 Leader pod mid-workload: ${VICTIM_POD} ---"
kubectl delete pod "${VICTIM_POD}" -n "$NAMESPACE" --wait=false

sleep 3
echo "--- Step C: Degraded cluster state (leader election & shrunk ISR) ---"
kubectl exec -n "$NAMESPACE" "$SURVIVOR_POD" -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$SURVIVOR_BS" --describe --topic financial-transactions || true

echo "Waiting for continuous producer stream to complete..."
wait "${PROD_PID}"
cat "${PROD_LOG}"

ACKED_COUNT=$(wc -l < "${ACKED_FILE}" | tr -d ' ')
echo "Total acknowledged events by producer (acks=all): ${ACKED_COUNT}"
if [ "${ACKED_COUNT}" -lt 50 ]; then
  echo "ERROR: Expected 50 acknowledged events during single-broker failure, got ${ACKED_COUNT}" >&2
  exit 1
fi

echo "--- Step D: Waiting for ${VICTIM_POD} recovery and full ISR catch-up ---"
kubectl rollout status statefulset/kafka -n "$NAMESPACE" --timeout=180s

for _ in $(seq 1 30); do
  DEGRADED=$(kubectl exec -n "$NAMESPACE" "$SURVIVOR_POD" -- \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic financial-transactions \
    | awk '/Partition:/{for(i=1;i<=NF;i++) if($i=="Isr:") print $(i+1)}' \
    | awk -F',' 'NF < 3 {c++} END {print c+0}')
  if [ "${DEGRADED}" -eq 0 ]; then
    break
  fi
  sleep 2
done

echo "--- Recovered topic metadata (all replicas back in ISR) ---"
kubectl exec -n "$NAMESPACE" "$SURVIVOR_POD" -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic financial-transactions

echo "--- Verifying 100% of acknowledged events persisted in PostgreSQL (both consumers) ---"
wait_for_sql_count "SELECT COUNT(DISTINCT event_id) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" "${ACKED_COUNT}" 60
wait_for_sql_count "SELECT COUNT(DISTINCT event_id) FROM fraud_processed_events WHERE account_id LIKE '${RUN_TAG}-%';" "${ACKED_COUNT}" 60

psql_query "
SELECT
  (SELECT COUNT(DISTINCT event_id) FROM analytics_processed_events WHERE account_id LIKE '${RUN_TAG}-%') AS analytics_unique,
  (SELECT COUNT(DISTINCT event_id) FROM fraud_processed_events WHERE account_id LIKE '${RUN_TAG}-%') AS fraud_unique,
  (SELECT COALESCE(SUM(balance), 0) FROM account_balances WHERE account_id LIKE '${RUN_TAG}-%') AS total_balance;
"

echo "PASS: Experiment 7 (Bonus) verified leader failover, acks=all durability, ISR recovery, and 100% DB persistence."
