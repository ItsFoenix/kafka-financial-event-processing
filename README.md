# Real-Time Financial Event Processing with Apache Kafka on Kubernetes (Minikube)

Core implementation for **Distributed Systems — Assignment 4**: an event-driven financial transaction processing pipeline built with **Apache Kafka 3.9 (KRaft mode)**, **PostgreSQL 16**, and three **Python 3.11 / FastAPI** microservices deployed on Kubernetes (Minikube).

---

## Architecture Overview

```
+-----------------------+        key=account_id        +-----------------------------------+
| transaction-producer  | ---------------------------> | Apache Kafka (StatefulSet, KRaft) |
| (Deployment, :8000)   |   financial-transactions     | Topic: financial-transactions (3p)|
+-----------------------+         (acks=all)           | Topic: financial-transactions-dlq |
                                                       +-----------------+-----------------+
                                                                         |
                                           +-----------------------------+-----------------------------+
                                           |                                                           |
                          Group: financial-analytics-group                            Group: fraud-detection-group
                                           v                                                           v
                        +-------------------------------------+                     +-------------------------------------+
                        | analytics-consumer (Deployment)     |                     | fraud-consumer (Deployment)         |
                        | - Account balances & aggregates     |                     | - Fraud rules & alerts              |
                        | - Ordered per-account history       |                     | - Independent audit statement       |
                        | - Manual commit + idempotency + DLQ |                     | - Manual commit + idempotency + DLQ |
                        +------------------+------------------+                     +------------------+------------------+
                                           |                                                           |
                                           +-----------------------------+-----------------------------+
                                                                         v
                                                      +-------------------------------------+
                                                      | PostgreSQL 16 (Deployment + PVC)    |
                                                      | - account_balances                  |
                                                      | - analytics_processed_events (PK)   |
                                                      | - fraud_processed_events (PK)       |
                                                      | - fraud_alerts / transaction_audit  |
                                                      | - dlq_records                       |
                                                      +-------------------------------------+
```

### Event Schema
Every valid event published to `financial-transactions` conforms to [`services/common/schemas.py`](services/common/schemas.py):
- `event_id` (UUID string, used as idempotency key)
- `transaction_id` (UUID string)
- `account_id` (string, used as Kafka partition key via `murmur2_random`)
- `event_type` (`deposit`, `withdrawal`, `transfer`, `status_change`)
- `amount` (decimal `>= 0`; `> 0` for deposit/withdrawal/transfer)
- `timestamp` (ISO-8601 UTC)
- `sequence_number` (integer `>= 1`, per-account ordering sequence)
- Optional: `target_account_id`, `account_status`, `currency`, `metadata`

---

## Project Structure

```
.
├── docker-compose.yml                # Local Docker integration verification stack (1-broker core)
├── docker-compose.bonus.yml          # Local Docker integration verification stack (3-broker bonus)
├── docs/
│   ├── technical_report.html         # Print-ready Persian technical report (RTL/BiDi)
│   ├── technical_report.pdf          # Rendered A4 PDF report (<= 10 pages)
│   └── demo_script.md                # 12-14 minute Persian demo recording guide
├── k8s/
│   ├── kustomization.yaml
│   ├── 00-namespace.yaml             # Namespace: financial-events
│   ├── 01-configmap.yaml             # App & Kafka KRaft ConfigMaps
│   ├── 02-secret.yaml                # DB credentials & Kafka CLUSTER_ID
│   ├── 03-postgres.yaml              # PostgreSQL PVC, Deployment, Service
│   ├── 04-kafka-statefulset.yaml     # Kafka KRaft StatefulSet (PVC, headless + client Service)
│   ├── 05-kafka-topics-job.yaml      # Topic init Job (3 partitions + DLQ topic)
│   ├── 06-producer.yaml              # Producer Deployment & NodePort Service (:30080)
│   ├── 07-analytics-consumer.yaml    # Financial Analytics Consumer Deployment & Service
│   └── 08-fraud-consumer.yaml        # Fraud Detection Consumer Deployment & Service
├── k8s-bonus/
│   ├── kustomization.yaml            # Kustomize overlay for 3-broker KRaft cluster
│   ├── patch-configmap.yaml          # 3-broker quorum voters, RF=3, min.insync.replicas=2, 3-node bootstrap
│   ├── patch-kafka-statefulset.yaml  # replicas=3, tuned JVM heap & resource requests
│   └── patch-topics-job.yaml         # Waits for 3 brokers & creates RF=3, min.insync.replicas=2 topics
├── scripts/
│   ├── common.sh                     # Shared kubectl/psql/kafka helpers
│   ├── deploy-minikube.sh            # Build images in Minikube & deploy Core stack (1 broker)
│   ├── deploy-minikube-bonus.sh      # Build images in Minikube & deploy Bonus stack (3 brokers)
│   ├── exp1-parallel-consumers.sh    # Experiment 1: Parallel partition consumption
│   ├── exp2-consumer-failure.sh      # Experiment 2: Pod deletion & rebalance
│   ├── exp3-duplicate-replay.sh      # Experiment 3: Duplicate event_id idempotency
│   ├── exp4-partition-ordering.sh    # Experiment 4: Key hashing & per-account ordering
│   ├── exp5-invalid-dlq.sh           # Experiment 5: Validation/retry -> DLQ & recovery
│   ├── exp6-offset-restart.sh        # Experiment 6: Offset reset & safe replay
│   └── exp7-bonus-broker-failure.sh  # Experiment 7 (Bonus): Leader broker kill & ISR recovery
└── services/
    ├── common/
    │   ├── consumer_base.py          # Manual commit, rebalance hooks, retry & DLQ engine
    │   ├── logging_utils.py          # Structured JSON logger
    │   └── schemas.py                # Pydantic FinancialEvent & DLQEnvelope models
    ├── producer/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── app.py                    # FastAPI + CLI producer
    ├── analytics-consumer/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── app.py                    # Consumer Group: financial-analytics-group
    └── fraud-consumer/
        ├── Dockerfile
        ├── requirements.txt
        └── app.py                    # Consumer Group: fraud-detection-group
```

---

## Container Registry Images

Pre-built multi-arch manifests are published on Docker Hub (`docker.io/itsmjmdy`) and referenced directly in `k8s/`:

| Service | Exact Image Reference | Digest |
|---|---|---|
| Producer (`transaction-producer`) | `docker.io/itsmjmdy/financial-producer:1.0.0` | `sha256:dc595b634a9a77062149295efba543169f34209e0c06974f716fa5549b1b454a` |
| Analytics Consumer (`analytics-consumer`) | `docker.io/itsmjmdy/financial-analytics-consumer:1.0.0` | `sha256:ebc155cb9a707aba791ff3f1f9340273610e31dc65627f4a3080125973e3d3c8` |
| Fraud Consumer (`fraud-consumer`) | `docker.io/itsmjmdy/financial-fraud-consumer:1.0.0` | `sha256:c130aa8b2f100d1f1df9b6e77056a73bb85e2baf15cdc41227abb9897a5f0e87` |

Because `imagePullPolicy: IfNotPresent` is configured, Minikube either pulls these images directly from Docker Hub or uses the locally built/loaded images from `./scripts/deploy-minikube.sh`.

---

## Step 1: Build Images & Deploy to Minikube

Ensure `minikube`, `kubectl`, and `docker` are installed, then run:

```bash
chmod +x scripts/*.sh
./scripts/deploy-minikube.sh
```

Or run the steps manually:

```bash
# 1. Start Minikube (if not running)
minikube start --cpus=2 --memory=4096

# 2. Build all three service images (tagged for docker.io/itsmjmdy) and load into Minikube,
#    OR skip this step to pull directly from Docker Hub.
docker build -t docker.io/itsmjmdy/financial-producer:1.0.0 -f services/producer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-analytics-consumer:1.0.0 -f services/analytics-consumer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-fraud-consumer:1.0.0 -f services/fraud-consumer/Dockerfile .

minikube image load docker.io/itsmjmdy/financial-producer:1.0.0
minikube image load docker.io/itsmjmdy/financial-analytics-consumer:1.0.0
minikube image load docker.io/itsmjmdy/financial-fraud-consumer:1.0.0

# 4. Apply Kubernetes manifests in order
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-configmap.yaml
kubectl apply -f k8s/02-secret.yaml
kubectl apply -f k8s/03-postgres.yaml
kubectl apply -f k8s/04-kafka-statefulset.yaml

kubectl rollout status deployment/postgres -n financial-events --timeout=120s
kubectl rollout status statefulset/kafka -n financial-events --timeout=180s

kubectl apply -f k8s/05-kafka-topics-job.yaml
kubectl wait --for=condition=complete job/kafka-topic-init -n financial-events --timeout=120s

kubectl apply -f k8s/06-producer.yaml
kubectl apply -f k8s/07-analytics-consumer.yaml
kubectl apply -f k8s/08-fraud-consumer.yaml

kubectl rollout status deployment/transaction-producer -n financial-events
kubectl rollout status deployment/analytics-consumer -n financial-events
kubectl rollout status deployment/fraud-consumer -n financial-events
```

Verify the deployed workloads, PVCs, and topics:

```bash
kubectl get pods,svc,pvc,statefulset,deployments -n financial-events
kubectl exec -n financial-events kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe
```

---

## Step 2: Producer API & CLI Usage

Forward the producer port locally (`kubectl port-forward -n financial-events svc/transaction-producer 18080:8000`) or use `minikube service transaction-producer -n financial-events --url`.

- **Valid single event**:
  ```bash
  curl -X POST http://127.0.0.1:18080/events \
    -H "Content-Type: application/json" \
    -d '{"account_id":"ACC-101","event_type":"deposit","amount":"12000.00","sequence_number":1}'
  ```
- **Ordered per-account batch**:
  ```bash
  curl -X POST http://127.0.0.1:18080/events/ordered-batch \
    -H "Content-Type: application/json" \
    -d '{"accounts":["ACC-1","ACC-2","ACC-3"],"events_per_account":5}'
  ```
- **Invalid/malformed event**:
  ```bash
  curl -X POST http://127.0.0.1:18080/events/invalid \
    -H "Content-Type: application/json" \
    -d '{"mode":"negative_amount","account_id":"ACC-BAD"}'
  ```
- **Producer CLI inside pod**:
  ```bash
  kubectl exec -n financial-events deploy/transaction-producer -- \
    python app.py cli send --account-id ACC-CLI-1 --event-type deposit --amount 500.00 --sequence 1
  ```

---

## Step 3: Run the 6 Required Experiments

Each script verifies outcomes using **both Kafka state (`kafka-consumer-groups.sh`, `kafka-topics.sh`, `kafka-console-consumer.sh`) and PostgreSQL queries**:

```bash
# Experiment 1: Parallel Consumer Processing (3 replicas, 3 partitions)
./scripts/exp1-parallel-consumers.sh

# Experiment 2: Consumer Pod Failure & Rebalance (zero message loss)
./scripts/exp2-consumer-failure.sh

# Experiment 3: Repeated Event / Replay Idempotency
./scripts/exp3-duplicate-replay.sh

# Experiment 4: Partition Key & Per-Account Ordering
./scripts/exp4-partition-ordering.sh

# Experiment 5: Invalid Event, Bounded Retries, DLQ & Recovery
./scripts/exp5-invalid-dlq.sh

# Experiment 6: Offset Restart & Replay Protection
./scripts/exp6-offset-restart.sh
```

---

## Step 4: Manual Kafka & PostgreSQL Inspection Commands

- **Inspect consumer groups, partition owners, and lag**:
  ```bash
  kubectl exec -n financial-events kafka-0 -- \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group financial-analytics-group

  kubectl exec -n financial-events kafka-0 -- \
    /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fraud-detection-group
  ```
- **Inspect DLQ topic messages directly**:
  ```bash
  kubectl exec -n financial-events kafka-0 -- \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic financial-transactions-dlq --from-beginning --timeout-ms 4000
  ```
- **Inspect PostgreSQL tables**:
  ```bash
  kubectl exec -n financial-events deploy/postgres -- \
    psql -U finuser -d financial_db -c "SELECT * FROM account_balances ORDER BY account_id;"

  kubectl exec -n financial-events deploy/postgres -- \
    psql -U finuser -d financial_db -c "SELECT * FROM fraud_alerts ORDER BY id DESC LIMIT 20;"

  kubectl exec -n financial-events deploy/postgres -- \
    psql -U finuser -d financial_db -c "SELECT dlq_id, consumer_group, error_type, retry_count, status FROM dlq_records ORDER BY id DESC LIMIT 20;"
  ```
- **Inspect structured JSON logs & health/metrics**:
  ```bash
  kubectl logs -n financial-events deploy/analytics-consumer --tail=50
  kubectl logs -n financial-events deploy/fraud-consumer --tail=50
  ```

---

## Step 5: Bonus Phase — 3-Broker KRaft Cluster, Replication & Broker Failure

The [`k8s-bonus/`](k8s-bonus/kustomization.yaml) Kustomize overlay expands the single-broker core setup into a **3-broker Kafka KRaft cluster** (`kafka-0`, `kafka-1`, `kafka-2`) with:
- `KAFKA_CONTROLLER_QUORUM_VOTERS` across all 3 brokers (`0@kafka-0...:9093,1@kafka-1...:9093,2@kafka-2...:9093`)
- Tuned JVM heap (`-Xms256m -Xmx512m`) and resource requests (`150m` CPU / `450Mi` RAM per broker)
- Topics `financial-transactions` and `financial-transactions-dlq`: **3 partitions**, **replication-factor 3**, `min.insync.replicas=2`
- Internal `__consumer_offsets`: **replication-factor 3**, `min.insync.replicas=2`
- Producer & Consumers bootstrapping from all 3 brokers (`kafka-0`, `kafka-1`, `kafka-2`), with Producer `acks=all` and `enable.idempotence=True`

### Deploy Bonus 3-Broker Mode on Minikube

Recommended Minikube resources for 3 Kafka brokers + PostgreSQL + microservices:

```bash
minikube start --cpus=4 --memory=6144
```

Deploy using the bonus script (automatically cleans a prior 1-broker namespace if switching from Core):

```bash
chmod +x scripts/*.sh
./scripts/deploy-minikube-bonus.sh
```

Or deploy manually with `kubectl apply -k`:

```bash
docker build -t docker.io/itsmjmdy/financial-producer:1.0.0 -f services/producer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-analytics-consumer:1.0.0 -f services/analytics-consumer/Dockerfile .
docker build -t docker.io/itsmjmdy/financial-fraud-consumer:1.0.0 -f services/fraud-consumer/Dockerfile .
minikube image load docker.io/itsmjmdy/financial-producer:1.0.0
minikube image load docker.io/itsmjmdy/financial-analytics-consumer:1.0.0
minikube image load docker.io/itsmjmdy/financial-fraud-consumer:1.0.0

# If switching from 1-broker core mode, remove old single-node quorum PVCs first:
kubectl delete namespace financial-events --ignore-not-found=true

kubectl apply -k k8s-bonus/
kubectl rollout status deployment/postgres -n financial-events --timeout=120s
kubectl rollout status statefulset/kafka -n financial-events --timeout=300s
kubectl wait --for=condition=complete job/kafka-topic-init -n financial-events --timeout=180s
kubectl rollout status deployment/transaction-producer -n financial-events
kubectl rollout status deployment/analytics-consumer -n financial-events
kubectl rollout status deployment/fraud-consumer -n financial-events
```

### Run Bonus Experiment 7 (Leader Broker Failure & Replica Recovery)

```bash
./scripts/exp7-bonus-broker-failure.sh
```

This script:
1. Captures baseline `kafka-topics.sh --describe` (Leader, Replicas `0,1,2`, ISR `0,1,2`) and `__consumer_offsets` replication state.
2. Produces 50 `acks=all` events continuously while deleting the active Partition 0 Leader pod (`kafka-<leader>`).
3. Verifies automatic leader election, ISR shrinking to 2 replicas (`>= min.insync.replicas=2`), and zero failed producer acknowledgements.
4. Waits for the deleted broker pod to recover, confirms all 3 replicas rejoin ISR (`0,1,2`), and verifies 100% of acknowledged `event_id`s exist in both `analytics_processed_events` and `fraud_processed_events`.

### Local Docker Compose Bonus Verification

To test the 3-broker cluster locally without Minikube:

```bash
docker compose -f docker-compose.bonus.yml up -d
# Inspect topics/replication:
docker compose -f docker-compose.bonus.yml exec kafka-0 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-0:9092 --describe
# Tear down:
docker compose -f docker-compose.bonus.yml down -v
```
