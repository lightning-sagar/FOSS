# Kubernetes Log Processing Stack on kind

## 1. Project Overview

### Problem Statement

This project builds a complete log-processing pipeline on a multi-node `kind` Kubernetes cluster. The goal is to receive log events through Kafka, process them with Logstash, store them in Elasticsearch, visualize them in Kibana, and automatically scale the processing tier with a Horizontal Pod Autoscaler (HPA) when load increases.

### What This Project Solves

- Decouples producers from processors by using Kafka as a buffer.
- Lets Logstash scale horizontally when CPU load rises.
- Stores searchable logs in Elasticsearch.
- Exposes Kibana for exploration and dashboarding.
- Keeps the setup reproducible with commented Kubernetes manifests.

### Important Note About Kafka Image

The prompt requested `bitnami/kafka:3.6.0`. That public tag is no longer available on Docker Hub, and the live cluster initially failed with `ImagePullBackOff`. To keep Kafka at version `3.6.0` and still make the system work, this project uses:

```yaml
image: bitnamilegacy/kafka:3.6.0-debian-11-r0
```

This is the working Bitnami legacy mirror for Kafka 3.6.0.

## 2. Architecture

### Architecture Explanation

1. Application logs are produced into Kafka topic `app-logs`.
2. Logstash consumes the topic and enriches each event.
3. Logstash writes processed documents into Elasticsearch index `kafka-logs-*`.
4. Kibana connects to Elasticsearch for search and visualization.
5. HPA watches Logstash CPU usage and scales replicas between `1` and `10`.

### Architecture Diagram

```text
+-------------------+
| Log Producer/Test |
+---------+---------+
          |
          v
+-------------------+       +--------------------+
| Kafka             | <---> | Zookeeper          |
| topic: app-logs   |       | metadata service   |
+---------+---------+       +--------------------+
          |
          v
+-----------------------------+
| Logstash Deployment         |
| consumes Kafka, processes   |
| HPA scales on CPU usage     |
+---------+-------------------+
          |
          v
+-----------------------------+
| Elasticsearch StatefulSet   |
| 2-node cluster              |
+---------+-------------------+
          |
          v
+-----------------------------+
| Kibana                      |
| dashboards/search           |
+-----------------------------+
```

## 3. File Layout

```text
.
|-- elasticsearch.yaml
|-- hpa.yaml
|-- kafka.yaml
|-- kibana.yaml
|-- logstash.yaml
|-- readme.md
|-- zookeeper.yaml
`-- cluster-config/
    `-- kind-cluster.yml
```

`cluster-config/kind-cluster.yml` was moved out of the repo root so this deployment command works cleanly:

```powershell
kubectl apply -f .
```

## 4. Step-by-Step Setup

### Prerequisites

- A working multi-node `kind` cluster
- Namespace `logging`
- `kubectl`, `docker`, and `kind`

### Step 1. Verify Metrics Server

Check whether `metrics-server` exists:

```powershell
kubectl get deployment metrics-server -n kube-system
```

If it is missing, install it:

```powershell
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
```

Patch it for kind so kubelet TLS does not block metrics scraping:

```powershell
kubectl patch deployment metrics-server -n kube-system --type='json' -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
```

Verify node metrics:

```powershell
kubectl top nodes
```

Why this matters:
`HPA` depends on the Metrics API. Without it, autoscaling cannot react to CPU usage.

### Step 2. Deploy Zookeeper

Apply the manifest:

```powershell
kubectl apply -f zookeeper.yaml
kubectl rollout status deployment/zookeeper -n logging --timeout=300s
```

What it does:
- Creates a `Service` named `zookeeper`
- Creates a single `Deployment`
- Exposes port `2181`

### Step 3. Deploy Kafka

Load the working Kafka 3.6.0 image if needed:

```powershell
docker pull bitnamilegacy/kafka:3.6.0-debian-11-r0
```

Apply the manifest:

```powershell
kubectl apply -f kafka.yaml
kubectl rollout status statefulset/kafka -n logging --timeout=300s
```

What it does:
- Creates a `StatefulSet` with a stable identity
- Connects Kafka to `zookeeper:2181`
- Enables plaintext access for this lab
- Exposes Kafka internally on `kafka:9092`

### Step 4. Deploy Elasticsearch

Apply the manifest:

```powershell
kubectl apply -f elasticsearch.yaml
kubectl rollout status statefulset/elasticsearch -n logging --timeout=300s
```

What it does:
- Creates a 2-node Elasticsearch cluster
- Disables security for local lab simplicity
- Uses `node.store.allow_mmap=false` to avoid common kind/VM mmap issues
- Exposes `http://elasticsearch:9200`

### Step 5. Deploy Logstash

Apply the manifest:

```powershell
kubectl apply -f logstash.yaml
kubectl rollout status deployment/logstash -n logging --timeout=300s
```

What it does:
- Creates a `ConfigMap` containing the Logstash pipeline
- Consumes Kafka topic `app-logs`
- Writes into Elasticsearch index `kafka-logs-%{+YYYY.MM.dd}`
- Starts with one replica

### Step 6. Deploy Kibana

Apply the manifest:

```powershell
kubectl apply -f kibana.yaml
kubectl rollout status deployment/kibana -n logging --timeout=300s
```

Access options:

```powershell
kubectl port-forward svc/kibana -n logging 5601:5601
```

Then open:

```text
http://localhost:5601
```

The manifest also exposes Kibana through `NodePort 30601`.

### Step 7. Deploy HPA

Apply the manifest:

```powershell
kubectl apply -f hpa.yaml
kubectl get hpa -n logging
```

What it does:
- Targets `Deployment/logstash`
- Min replicas: `1`
- Max replicas: `10`
- Scales when average CPU exceeds `60%`

### Step 8. Deploy Everything from the Repo Root

After the non-Kubernetes kind config was moved out of the root, the full stack can be applied with one command:

```powershell
kubectl apply -f .
```

## 5. Load Testing

### Generate Sample Logs Into Kafka

This project was tested with Kafka's built-in producer performance tool from inside the broker pod:

```powershell
kubectl exec -n logging kafka-0 -- bash -lc '/opt/bitnami/kafka/bin/kafka-producer-perf-test.sh --topic app-logs --num-records 50000 --record-size 512 --throughput -1 --producer-props bootstrap.servers=kafka:9092 acks=1'
```

What it does:
- Produces `50,000` messages
- Sends them to Kafka topic `app-logs`
- Drives Logstash CPU high enough for HPA to scale out

## 6. Verification Steps

### Verify All Workloads

```powershell
kubectl get pods -n logging -o wide
kubectl get svc -n logging
kubectl get hpa -n logging
```

### Verify Metrics

```powershell
kubectl top nodes
```

### Verify Data Reached Elasticsearch

```powershell
kubectl exec -n logging elasticsearch-0 -- bash -lc 'curl -s http://localhost:9200/_cat/indices?v'
```

## 7. Real Outputs Captured During Validation

### `kubectl top nodes`

```text
NAME                        CPU(cores)   CPU(%)   MEMORY(bytes)   MEMORY(%)
log-cluster-control-plane   319m         2%       652Mi           8%
log-cluster-worker          268m         2%       2095Mi          27%
log-cluster-worker2         201m         1%       1736Mi          22%
```

### `kubectl get pods -n logging -o wide`

```text
NAME                        READY   STATUS    RESTARTS   AGE    IP            NODE
elasticsearch-0             1/1     Running   0          12h    10.244.2.8    log-cluster-worker2
elasticsearch-1             1/1     Running   0          12h    10.244.1.4    log-cluster-worker
kafka-0                     1/1     Running   0          114m   10.244.1.7    log-cluster-worker
kibana-76bdbb7ff6-z7qrs     1/1     Running   0          12h    10.244.1.5    log-cluster-worker
logstash-57795f994b-9mklb   1/1     Running   0          73m    10.244.2.17   log-cluster-worker2
zookeeper-d47f85b55-2tlvb   1/1     Running   0          12h    10.244.1.6    log-cluster-worker
```

### HPA Before Load

```text
NAME           REFERENCE             TARGETS        MINPODS   MAXPODS   REPLICAS   AGE
logstash-hpa   Deployment/logstash   cpu: 25%/60%   1         10        1          11h
```

### HPA During Load

```text
NAME           REFERENCE             TARGETS         MINPODS   MAXPODS   REPLICAS   AGE
logstash-hpa   Deployment/logstash   cpu: 323%/60%   1         10        9          12h
```

### HPA After Load Settled

```text
NAME           REFERENCE             TARGETS        MINPODS   MAXPODS   REPLICAS   AGE
logstash-hpa   Deployment/logstash   cpu: 18%/60%   1         10        1          12h
```

### Elasticsearch Index Check

```text
health status index                 uuid                   pri rep docs.count docs.deleted store.size pri.store.size
green  open   kafka-logs-2026.04.25 tG4zW2NeSC6KVvILKu2eJg   1   1      50484            0    129.2mb         64.6mb
```

### Producer Throughput Snapshot

```text
50000 records sent, 1756.666550 records/sec (0.86 MB/sec), 12126.17 ms avg latency, 17065.00 ms max latency
```

## 8. Auto-Scaling Explanation

`HPA` watches the average CPU utilization of the Logstash deployment. Because Logstash requests `200m` CPU, Kubernetes can compare actual usage to that request. When the average rises above `60%`, HPA increases the number of replicas. When CPU falls back below the threshold and the stabilization window passes, HPA scales the deployment back down.

Why scaling happened in this project:

- Kafka buffered a large burst of records.
- Logstash consumed and transformed them.
- The Ruby filter intentionally adds CPU work to make scaling visible.
- HPA detected CPU above target and increased replicas from `1` to `9`.
- After the backlog cleared, HPA returned Logstash to `1` replica.

## 9. Troubleshooting

### CrashLoopBackOff

Symptoms:
- Pods restart repeatedly
- `kubectl get pods -n logging` shows `CrashLoopBackOff`

Fixes:

```powershell
kubectl logs <pod-name> -n logging --previous
kubectl describe pod <pod-name> -n logging
```

Project-specific note:
- Logstash initially failed because both `api.http.host` and deprecated `http.host` were set.
- Removing the extra CLI override fixed startup.

### ImagePullBackOff

Symptoms:
- Kafka pod stuck in `ImagePullBackOff`

Fixes:

```powershell
kubectl describe pod kafka-0 -n logging
docker pull bitnamilegacy/kafka:3.6.0-debian-11-r0
kubectl delete pod kafka-0 -n logging
```

Project-specific note:
- `bitnami/kafka:3.6.0` no longer exists publicly.
- The working replacement is `bitnamilegacy/kafka:3.6.0-debian-11-r0`.

### Metrics Server Issues

Symptoms:
- `kubectl top nodes` fails
- `HPA` shows missing metrics

Fixes:

```powershell
kubectl get deployment metrics-server -n kube-system
kubectl get deployment metrics-server -n kube-system -o jsonpath="{.spec.template.spec.containers[0].args}"
kubectl patch deployment metrics-server -n kube-system --type='json' -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
kubectl rollout restart deployment metrics-server -n kube-system
kubectl top nodes
```

Project-specific note:
- In this cluster, `metrics-server` was already installed and already included `--kubelet-insecure-tls`.

### Kafka Issues

Symptoms:
- Producer cannot connect
- Logstash cannot consume

Checks:

```powershell
kubectl describe pod kafka-0 -n logging
kubectl exec -n logging kafka-0 -- bash -lc 'env | sort | grep KAFKA'
kubectl get svc kafka -n logging
```

What to verify:
- `KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181`
- `KAFKA_CFG_LISTENERS=PLAINTEXT://:9092`
- `KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092`

## 10. Key Learnings

- `kind` usually needs metrics-server patched with `--kubelet-insecure-tls`.
- Stateful components need stable service names and patient rollout checks.
- Public image tags can disappear; immutable or legacy tags are safer for labs.
- HPA depends on realistic CPU requests. Without requests, CPU scaling is unreliable.
- A short load burst can demonstrate both scale-out and scale-in behavior clearly.

## 11. Agent Command Log

Every command run during this build is logged below.

```text
Get-ChildItem -Force
rg --files
Get-Content zookeeper.yaml
Get-Content kafka.yaml
Get-Content readme.md
Get-Content kind-cluster.yml
kubectl get ns logging
kubectl get nodes -o wide
kubectl get deployment metrics-server -n kube-system
kubectl get deployment metrics-server -n kube-system -o jsonpath="{.spec.template.spec.containers[0].args}"
kubectl get pods -n kube-system -l k8s-app=metrics-server
kubectl top nodes
kubectl get all -n logging
kubectl describe pod kafka-0 -n logging
docker pull bitnami/kafka:3.6.0-debian-11-r0
docker pull bitnamilegacy/kafka:3.6.0-debian-11-r0
New-Item -ItemType Directory -Force -Path cluster-config | Out-Null; Move-Item -LiteralPath kind-cluster.yml -Destination cluster-config\kind-cluster.yml
Get-Content zookeeper.yaml
Get-Content kafka.yaml
Get-Content elasticsearch.yaml
Get-Content logstash.yaml
Get-Content kibana.yaml
Get-Content hpa.yaml
kind load docker-image bitnamilegacy/kafka:3.6.0-debian-11-r0 --name log-cluster
kubectl apply -f .
kubectl get pods -n logging -o wide
kubectl logs deployment/logstash -n logging --tail=200
kubectl get statefulset kafka -n logging -o jsonpath="{.spec.template.spec.containers[0].image}"
kubectl describe pod logstash-66c9c94bf4-hks67 -n logging
kubectl logs pod/logstash-66c9c94bf4-hks67 -n logging --previous --tail=200
kubectl apply -f logstash.yaml
kubectl delete pod kafka-0 -n logging
kubectl rollout restart deployment/logstash -n logging
kubectl get pods -n logging -o wide
kubectl describe pod kafka-0 -n logging
kubectl get hpa -n logging
kubectl rollout status deployment/zookeeper -n logging --timeout=300s
kubectl rollout status deployment/kibana -n logging --timeout=300s
kubectl rollout status deployment/logstash -n logging --timeout=300s
kubectl rollout status statefulset/kafka -n logging --timeout=300s
kubectl rollout status statefulset/elasticsearch -n logging --timeout=300s
kubectl get hpa logstash-hpa -n logging
kubectl get pods -n logging -l app=logstash
kubectl exec -n logging kafka-0 -- bash -lc "seq 1 20000 | while read i; do printf ..."
kubectl exec -n logging kafka-0 -- bash -lc 'for i in $(seq 1 20000); do printf ... | kafka-console-producer.sh ...'
kubectl exec -n logging kafka-0 -- bash -lc 'ls /opt/bitnami/kafka/bin/kafka-console-producer.sh'
kubectl exec -n logging kafka-0 -- bash -lc 'for i in $(seq 1 20000); do printf ... | /opt/bitnami/kafka/bin/kafka-console-producer.sh ...'
kubectl exec -n logging kafka-0 -- bash -lc '/opt/bitnami/kafka/bin/kafka-producer-perf-test.sh --topic app-logs --num-records 50000 --record-size 512 --throughput -1 --producer-props bootstrap.servers=kafka:9092 acks=1'
kubectl get hpa logstash-hpa -n logging
kubectl get pods -n logging -l app=logstash
kubectl top pods -n logging
kubectl exec -n logging elasticsearch-0 -- bash -lc 'curl -s http://localhost:9200/_cat/indices?v'
kubectl apply -f logstash.yaml
kubectl rollout restart deployment/logstash -n logging
kubectl get pods -n logging -o wide
kubectl get hpa logstash-hpa -n logging
kubectl top nodes
kubectl get pods -n logging -o wide
rg --files
Rename-Item -LiteralPath readme.md -NewName README.md
Get-Content README.md | Select-Object -Last 40
rg --files
```

## 12. Deployment Command

From the project root:

```powershell
kubectl apply -f .
```

## 13. Final Result

This project now includes:

- `zookeeper.yaml`
- `kafka.yaml`
- `elasticsearch.yaml`
- `logstash.yaml`
- `kibana.yaml`
- `hpa.yaml`
- `README.md`

The stack was validated on the live `kind` cluster in namespace `logging`, logs were indexed into Elasticsearch, and Logstash scaled out under load and back down afterward.
