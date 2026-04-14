# Kafka + PySpark + K8s CronJob Lab on Kubernetes

A minimal local lab to study how **Apache Kafka** and **PySpark** work together inside a **Kubernetes** cluster, scheduled by a native **Kubernetes CronJob**.

**What happens:**
1. A producer pod continuously sends fake sensor readings (JSON) to Kafka.
2. Every 5 minutes, a CronJob pod submits a SparkApplication to the Spark Operator.
3. PySpark reads all new Kafka messages since the last run and writes them as CSV files to your local `output/` folder.

---

## Architecture

```
 Your Mac
 ┌────────────────────────────────────────────────────────────────┐
 │  output/  ←──── minikube mount ─────────────────────────────┐  │
 └────────────────────────────────────────────────────────────╫──┘
                                                              │
 Minikube cluster (namespace: lab)                            │
 ┌────────────────────────────────────────────────────────────╫──┐
 │                                                            │  │
 │  ┌──────────────┐   JSON    ┌───────────────────────────┐  │  │
 │  │ kafka-producer│──────────▶  Kafka (sensor-readings) │  │  │
 │  │  (1 pod)     │  1 msg/s  └───────────────┬───────────┘  │  │
 │  └──────────────┘                           │              │  │
 │                                             │ every 5 min  │  │
 │  ┌──────────────┐  submit   ┌───────────────▼───────────┐  │  │
 │  │  K8s CronJob │──────────▶│  SparkApplication (CRD)   │  │  │
 │  │  (scheduler) │           │  driver + 2 executors     │──┘  │
 │  └──────────────┘           └───────────────────────────┘     │
 │                                                                │
 │  Spark Operator (watches SparkApplication CRDs)               │
 └────────────────────────────────────────────────────────────────┘
```

See [docs/architecture.md](docs/architecture.md) for a detailed description of each component.

---

## Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Docker Desktop | latest | https://www.docker.com/products/docker-desktop |
| Minikube | ≥ 1.32 | `brew install minikube` |
| kubectl | ≥ 1.28 | `brew install kubectl` |
| Helm | ≥ 3.14 | `brew install helm` |

Verify:
```bash
docker version
minikube version
kubectl version --client
helm version
```

---

## Step-by-step Setup

> Run all commands from the root of this project: `kafka_k8s_lab/`

### Step 1 — Start Minikube and apply base K8s resources

```bash
chmod +x scripts/*.sh
./scripts/01_start_minikube.sh
```

This creates a Minikube cluster named **lab** with 4 CPUs and 8 GB RAM, then applies:
- `k8s/namespace.yaml` → the `lab` namespace
- `k8s/rbac/spark-rbac.yaml` → ServiceAccount + Role for the Spark driver
- `k8s/storage/pv.yaml` + `pvc.yaml` → PersistentVolume for CSV output

### Step 2 — Install Kafka

```bash
./scripts/02_install_kafka.sh
```
Installs a single-broker Kafka (KRaft mode, no ZooKeeper) and creates the `sensor-readings` topic.

### Step 4 — Install Spark Operator

```bash
./scripts/03_install_spark_operator.sh
```
Installs the Kubeflow Spark Operator, which watches for `SparkApplication` resources.

### Step 5 — Build Docker images

```bash
./scripts/05_build_and_load_images.sh
```
Builds two images directly into Minikube's Docker daemon (no registry needed):
- `lab/kafka-producer:latest`
- `lab/spark-consumer:latest`

### Step 6 — Deploy the Kafka producer

```bash
./scripts/06_deploy_producer.sh
```
Starts the producer pod. You'll see log output like:
```
Sent: {'timestamp': '...', 'sensor_id': 'sensor-3', 'temperature': 24.1, 'humidity': 65.2}
```
Press `Ctrl+C` to stop tailing logs (the pod keeps running).

### Step 7 — Deploy the CronJob scheduler

```bash
./scripts/04_install_airflow.sh
```
Deploys a CronJob that triggers the PySpark job every 5 minutes. No UI needed.

To trigger a run immediately without waiting:
```bash
kubectl create job --from=cronjob/spark-trigger spark-trigger-manual -n lab
```

### Step 9 — Copy CSV files to your Mac

```bash
./scripts/08_copy_output.sh
```
Copies the CSV files from the PVC inside Minikube to your local `output/csv/` folder.

---

## Manual Spark Job (without the CronJob)

To run the Spark job once without waiting for the CronJob:
```bash
kubectl apply -f spark/k8s/spark_application.yaml -n lab

# Watch status
kubectl get sparkapplication -n lab -w

# View driver logs
kubectl logs -l spark-role=driver -n lab --tail=50
```

---

## Useful Commands

```bash
# Check all pods
kubectl get pods -n lab

# Kafka producer logs
kubectl logs -l app=kafka-producer -n lab -f

# Spark driver logs (after a job run)
kubectl logs -l spark-role=driver -n lab --tail=100

# CronJob status and recent runs
kubectl get cronjob spark-trigger -n lab
kubectl get jobs -n lab

# List SparkApplications (job history)
kubectl get sparkapplications -n lab

# Describe a SparkApplication (useful for debugging)
kubectl describe sparkapplication sensor-stream-to-csv -n lab
```

---

## Teardown

```bash
./scripts/teardown.sh
```
Removes all Helm releases and the Minikube cluster.
Your CSV files in `output/` are **not deleted**.

---

## Project Structure

```
kafka_k8s_lab/
├── README.md                         ← you are here
├── docs/
│   └── architecture.md               ← component details & data flow
├── scripts/
│   ├── 01_start_minikube.sh
│   ├── 02_install_kafka.sh
│   ├── 03_install_spark_operator.sh
│   ├── 04_install_airflow.sh          ← deploys the CronJob scheduler
│   ├── 05_build_and_load_images.sh
│   ├── 06_deploy_producer.sh
│   ├── 07_mount_output.sh
│   └── teardown.sh
├── k8s/
│   ├── namespace.yaml
│   ├── storage/
│   │   ├── pv.yaml
│   │   └── pvc.yaml
│   ├── rbac/
│   │   └── spark-rbac.yaml
│   └── cronjob/
│       ├── rbac.yaml                  ← ServiceAccount + Role for CronJob pod
│       ├── configmap.yaml             ← SparkApplication manifest
│       └── cronjob.yaml               ← CronJob (every 5 minutes)
├── producer/
│   ├── producer.py
│   ├── Dockerfile
│   └── k8s/deployment.yaml
├── spark/
│   ├── spark_consumer.py
│   ├── Dockerfile
│   └── k8s/spark_application.yaml
└── output/                           ← CSV files land here
```
