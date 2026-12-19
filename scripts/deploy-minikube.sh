#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1
export PATH="$PATH:/c/Program Files/Kubernetes/Minikube"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
NAMESPACE="financial-events"

cd "${REPO_ROOT}"

echo "=== 1. Checking Minikube status ==="
if ! minikube status >/dev/null 2>&1; then
  echo "Starting Minikube..."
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

echo "=== 3. Applying Kubernetes manifests ==="
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-configmap.yaml
kubectl apply -f k8s/02-secret.yaml
kubectl apply -f k8s/03-postgres.yaml
kubectl apply -f k8s/04-kafka-statefulset.yaml

echo "Waiting for PostgreSQL and Kafka to become ready..."
kubectl rollout status deployment/postgres -n "${NAMESPACE}" --timeout=120s
kubectl rollout status statefulset/kafka -n "${NAMESPACE}" --timeout=180s

echo "=== 4. Running Kafka topic initialization Job ==="
kubectl delete job kafka-topic-init -n "${NAMESPACE}" --ignore-not-found=true
kubectl apply -f k8s/05-kafka-topics-job.yaml
kubectl wait --for=condition=complete job/kafka-topic-init -n "${NAMESPACE}" --timeout=120s
kubectl logs job/kafka-topic-init -n "${NAMESPACE}"

echo "=== 5. Deploying Producer and Consumer applications ==="
kubectl apply -f k8s/06-producer.yaml
kubectl apply -f k8s/07-analytics-consumer.yaml
kubectl apply -f k8s/08-fraud-consumer.yaml

kubectl rollout status deployment/transaction-producer -n "${NAMESPACE}" --timeout=120s
kubectl rollout status deployment/analytics-consumer -n "${NAMESPACE}" --timeout=120s
kubectl rollout status deployment/fraud-consumer -n "${NAMESPACE}" --timeout=120s

echo "=== 6. Cluster state summary ==="
kubectl get pods,svc,pvc,statefulset,deployments -n "${NAMESPACE}"
