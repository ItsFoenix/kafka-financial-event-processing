#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1
export PATH="$PATH:/c/Program Files/Kubernetes/Minikube"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="financial-events"
CLEAN_DEPLOY="${1:-}"

cd "${REPO_ROOT}"

echo "=== 1. Checking Minikube status ==="
if ! minikube status >/dev/null 2>&1; then
  echo "Starting Minikube with resources suitable for 3-broker Kafka..."
  minikube start --cpus=4 --memory=6144
fi

echo "=== 2. Building service images (tagged for docker.io/itsmjmdy) and loading into Minikube ==="
docker build -t docker.io/itsmjmdy/financial-producer:1.0.0 -f services/producer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-analytics-consumer:1.0.0 -f services/analytics-consumer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-fraud-consumer:1.0.0 -f services/fraud-consumer/Dockerfile .

for img in \
  docker.io/itsmjmdy/financial-producer:1.0.0 \
  docker.io/itsmjmdy/financial-analytics-consumer:1.0.0 \
  docker.io/itsmjmdy/financial-fraud-consumer:1.0.0; do
  echo "Loading ${img} into Minikube..."
  minikube image load "${img}"
done

for base_img in postgres:16-alpine apache/kafka:3.9.0; do
  if docker image inspect "${base_img}" >/dev/null 2>&1; then
    echo "Loading cached ${base_img} into Minikube..."
    minikube image load "${base_img}"
  fi
done

# Switching from 1-broker core to 3-broker KRaft requires clean Kafka PVCs/quorum state.
EXISTING_REPLICAS=$(kubectl get statefulset kafka -n "${NAMESPACE}" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "0")
if [ "$CLEAN_DEPLOY" = "--clean" ] || [ "${EXISTING_REPLICAS:-0}" = "1" ]; then
  echo "=== Cleaning previous ${NAMESPACE} deployment so 3-broker KRaft quorum initializes cleanly ==="
  kubectl delete namespace "${NAMESPACE}" --ignore-not-found=true --wait=true
fi

echo "=== 3. Applying 3-broker Bonus Kustomize overlay ==="
kubectl delete job kafka-topic-init -n "${NAMESPACE}" --ignore-not-found=true 2>/dev/null || true
kubectl apply -k k8s-bonus

echo "Waiting for PostgreSQL and all 3 Kafka KRaft brokers..."
kubectl rollout status deployment/postgres -n "${NAMESPACE}" --timeout=120s
kubectl rollout status statefulset/kafka -n "${NAMESPACE}" --timeout=300s

echo "Waiting for Kafka topic initialization Job (RF=3, min.insync.replicas=2)..."
kubectl wait --for=condition=complete job/kafka-topic-init -n "${NAMESPACE}" --timeout=180s
kubectl logs job/kafka-topic-init -n "${NAMESPACE}"

echo "Waiting for Producer and Consumer deployments..."
kubectl rollout status deployment/transaction-producer -n "${NAMESPACE}" --timeout=120s
kubectl rollout status deployment/analytics-consumer -n "${NAMESPACE}" --timeout=120s
kubectl rollout status deployment/fraud-consumer -n "${NAMESPACE}" --timeout=120s

echo "=== 4. Cluster & Topic Verification ==="
kubectl get pods,svc,pvc,statefulset,deployments -n "${NAMESPACE}"
kubectl exec -n "${NAMESPACE}" kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-0.kafka-headless.financial-events.svc.cluster.local:9092 --describe
