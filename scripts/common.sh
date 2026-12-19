#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1
export NAMESPACE="${NAMESPACE:-financial-events}"
export PRODUCER_PORT="${PRODUCER_PORT:-28080}"
export ANALYTICS_PORT="${ANALYTICS_PORT:-28081}"
export PATH="$PATH:/c/Program Files/Kubernetes/Minikube"

if command -v python3 >/dev/null 2>&1 && python3 -c "import sys" >/dev/null 2>&1; then
  PYTHON_BIN="python3"
elif command -v python >/dev/null 2>&1 && python -c "import sys" >/dev/null 2>&1; then
  PYTHON_BIN="python"
else
  echo "ERROR: Neither python3 nor python found in PATH" >&2
  exit 1
fi
export PYTHON_BIN

PF_PIDS=()

cleanup_port_forwards() {
  for pid in "${PF_PIDS[@]:-}"; do
    if kill -0 "$pid" >/dev/null 2>&1; then
      kill "$pid" >/dev/null 2>&1 || true
    fi
  done
}
trap cleanup_port_forwards EXIT

start_port_forward() {
  local svc="$1"
  local local_port="$2"
  local remote_port="$3"
  kubectl port-forward -n "$NAMESPACE" "svc/${svc}" "${local_port}:${remote_port}" >/dev/null 2>&1 &
  local pid=$!
  PF_PIDS+=("$pid")
  for _ in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${local_port}/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: Port-forward to svc/${svc} on ${local_port} failed to become ready" >&2
  return 1
}

psql_query() {
  local sql="$1"
  kubectl exec -n "$NAMESPACE" deploy/postgres -- \
    psql -U finuser -d financial_db -v ON_ERROR_STOP=1 -c "$sql"
}

psql_scalar() {
  local sql="$1"
  kubectl exec -n "$NAMESPACE" deploy/postgres -- \
    psql -U finuser -d financial_db -t -A -v ON_ERROR_STOP=1 -c "$sql" | tr -d '\r'
}

kafka_describe_topic() {
  local topic="$1"
  kubectl exec -n "$NAMESPACE" kafka-0 -- \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$topic"
}

kafka_describe_group() {
  local group="$1"
  kubectl exec -n "$NAMESPACE" kafka-0 -- \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group "$group"
}

wait_for_sql_count() {
  local sql="$1"
  local expected="$2"
  local timeout_sec="${3:-60}"
  local elapsed=0
  local actual="0"
  while [ "$elapsed" -lt "$timeout_sec" ]; do
    actual=$(psql_scalar "$sql" || echo "0")
    if [ "${actual:-0}" -ge "$expected" ]; then
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  echo "ERROR: Timed out waiting for SQL ($sql) >= $expected (last=$actual)" >&2
  return 1
}
