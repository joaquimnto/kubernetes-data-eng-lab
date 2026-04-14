# Architecture — Kafka + PySpark + Airflow Lab

This document explains each component in the lab, why it exists, and how data flows through the system.

---

## Components

### 1. Minikube
A tool that runs a single-node Kubernetes cluster inside a Docker container (or VM) on your Mac.
It gives you a real Kubernetes API server, scheduler, and kubelet — all the things a production cluster has — without needing a cloud account.

**Profile name:** `lab` (avoids conflicts if you have other Minikube clusters)

---

### 2. Apache Kafka (Bitnami Helm chart)

**What it is:** A distributed event streaming platform. Producers write messages to *topics*. Consumers read from topics. Messages are stored durably and can be replayed.

**Why KRaft mode?** Kafka traditionally required ZooKeeper for cluster coordination. KRaft (Kafka Raft) replaces ZooKeeper with a built-in consensus protocol. For a single-node lab, KRaft is simpler and faster to start.

**Lab config:**
- 1 broker (`replicaCount=1`)
- 1 topic: `sensor-readings` with 3 partitions
- No authentication (PLAINTEXT, simplest for a lab)

**Internal DNS:** `kafka.lab.svc.cluster.local:9092`
Kubernetes creates a DNS entry for every Service. `<service-name>.<namespace>.svc.cluster.local` always resolves to the Service's ClusterIP.

---

### 3. Kafka Producer (`producer/`)

**What it is:** A Python script (`producer.py`) packaged as a Docker image and deployed as a Kubernetes Deployment.

**How it works:**
1. Connects to Kafka at `kafka.lab.svc.cluster.local:9092`
2. Every 1 second, generates a fake sensor reading:
   ```json
   {
     "timestamp": "2024-01-15T10:30:00.123456+00:00",
     "sensor_id": "sensor-3",
     "temperature": 24.1,
     "humidity": 65.2
   }
   ```
3. Sends the JSON as a Kafka message to the `sensor-readings` topic

**Library:** `confluent-kafka` — the official Confluent Kafka Python client, backed by `librdkafka` (C library, very performant).

---

### 4. Kubeflow Spark Operator

**What it is:** A Kubernetes *Operator* — a controller that extends Kubernetes with custom resources.

**What it adds:** A new resource type called `SparkApplication`. When you create a SparkApplication YAML, the operator:
1. Creates the Spark *driver* pod
2. The driver uses the Kubernetes API to create *executor* pods
3. The operator monitors their lifecycle
4. Cleans up completed pods

**Why use it?** Without the operator, you'd have to `spark-submit` to Kubernetes manually, manage pod cleanup yourself, and handle failures. The operator automates all of this.

---

### 5. PySpark Job (`spark/`)

**What it is:** A Python script (`spark_consumer.py`) that uses PySpark's Structured Streaming API.

**Key concepts:**

#### Structured Streaming
Spark treats a stream as an *unbounded table* that keeps growing. Your query is defined once; Spark figures out how to process new data incrementally.

#### Trigger.AvailableNow()
Instead of running forever, Spark processes all messages currently in Kafka (since the last checkpoint) and then **stops**. This is called a "one-time micro-batch" or "batch trigger". Perfect for scheduled jobs managed by Airflow.

#### Checkpointing
Spark writes progress information (which Kafka offsets it has read) to the checkpoint directory (`/output/checkpoints/`). On the next run, Spark reads the checkpoint and starts from where it left off — no duplicate reads, no missed messages.

#### Output
CSV files written to `/output/csv/`. Each Spark executor writes its own partition file:
- `part-00000-<uuid>.csv` (written by executor 0)
- `part-00001-<uuid>.csv` (written by executor 1)

---

### 6. Airflow (`airflow/`)

**What it is:** A workflow orchestration platform. You define *DAGs* (Directed Acyclic Graphs) — sequences of tasks with dependencies — and Airflow schedules and executes them.

**Lab config:** `LocalExecutor` — tasks run as subprocesses within the scheduler pod. Simpler than `KubernetesExecutor` (which creates a new pod for every task).

**The DAG (`sensor_pipeline.py`):**

```
submit_spark_job  →  watch_spark_job
```

| Task | Operator | What it does |
|------|----------|--------------|
| `submit_spark_job` | `SparkKubernetesOperator` | Creates a SparkApplication resource in Kubernetes |
| `watch_spark_job` | `SparkKubernetesSensor` | Polls the SparkApplication every 20s until COMPLETED or FAILED |

**Schedule:** `*/5 * * * *` = every 5 minutes

---

### 7. Storage — PersistentVolume + minikube mount

**The problem:** Spark pods need a place to write CSV files that you can read on your Mac. Kubernetes pods are ephemeral — they can't directly write to your host filesystem.

**The solution:**
```
Your Mac ./output/  ←──── 9P network filesystem ────→  /output inside Minikube VM
                                (minikube mount)
                                                              ↑
                                               PV (hostPath: /output)
                                               PVC (claims the PV)
                                               Pod (mounts the PVC at /output)
```

- `minikube mount ./output:/output` — creates a bidirectional filesystem bridge (9P protocol)
- `PersistentVolume` (hostPath) — tells Kubernetes "the storage is at /output on the node"
- `PersistentVolumeClaim` — the Spark pods request this storage by name
- Pod `volumeMount` — mounts the PVC at `/output` inside the container

---

## Data Flow

```
1s interval                   every 5 min
    │                               │
    ▼                               ▼
producer.py ──JSON──▶ Kafka ──▶ Spark job ──CSV──▶ /output/csv/
                    (topic)   (reads new            (on your Mac)
                              messages via
                              checkpoint)
```

### Detailed message journey:

1. **producer.py** creates a JSON string and calls `producer.produce(topic, value)`
2. **librdkafka** buffers the message and sends it to the Kafka broker
3. **Kafka broker** appends the message to the `sensor-readings` topic log (partition determined by round-robin since we don't set a key)
4. **Airflow** (`*/5 * * * *`) calls `SparkKubernetesOperator` → creates a `SparkApplication` resource
5. **Spark Operator** reads the `SparkApplication` → creates the driver pod
6. **Spark driver** launches 2 executor pods via the Kubernetes API
7. **Spark executors** connect to Kafka, read messages from the committed checkpoint offset
8. **Spark** parses JSON, applies the schema, writes rows to CSV files via the executors
9. **CSV files** appear in `/output/csv/` inside the Minikube VM
10. **minikube mount** (9P filesystem) syncs the files to `./output/csv/` on your Mac

---

## Why These Tools Together?

| Need | Tool | Why |
|------|------|-----|
| Stream ingestion | Kafka | Decouples producer from consumer; messages persist if consumer is down |
| Batch processing | PySpark | Handles large data volumes; rich transformation API; runs on K8s natively |
| Scheduling | Airflow | Visualizes pipelines; handles retries; connects to hundreds of systems |
| Orchestration | Kubernetes | Runs all components reliably; handles pod restarts; manages resources |
