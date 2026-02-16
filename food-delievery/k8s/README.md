# Food Delivery Platform – Kubernetes Deployment

Production-grade Kubernetes manifests for the event-driven Food Delivery microservices platform (Kafka-based).

## Folder Structure

```
k8s/
├── base/                    # Base Kustomize – microservices only
│   ├── namespace.yaml
│   ├── api-gateway/
│   ├── order-service/
│   ├── payment-service/
│   ├── restaurant-service/
│   ├── delivery-service/
│   ├── notification-service/
│   └── location-service/
├── infra/                  # Kafka, Zookeeper, PostgreSQL, Redis (namespace: food-delivery-infra)
│   ├── zookeeper/
│   ├── kafka/
│   ├── postgresql/
│   └── redis/
├── observability/          # Prometheus, Grafana, Jaeger, OpenTelemetry (namespace: food-delivery-observability)
├── ingress/                # NGINX Ingress, TLS (cert-manager)
├── rbac/                   # ServiceAccounts, Roles, RoleBindings
├── network-policies/       # Default-deny and allow rules
├── overlays/
│   ├── dev/
│   ├── staging/
│   └── prod/
├── deployment-strategies/   # Blue/Green and Canary examples
└── README.md
helm/
└── food-delivery/          # Helm chart (values.yaml, values-dev.yaml, values-prod.yaml)
```

---

## Scaling Strategy

### API Gateway scaling

- **HPA**: CPU 70%, memory 80%; min 2, max 10 replicas.
- **Scaling up**: Short stabilization (0s) so traffic spikes are handled quickly.
- **Scaling down**: 300s stabilization to avoid flapping; max 25% of pods per minute.
- **Anti-affinity**: Prefer spreading pods across nodes/zones to reduce blast radius.

### Scaling consumers safely

- **Partition-to-consumer**: For a topic with **P** partitions, at most **P** consumers in the same group can get partitions; extra replicas sit idle. Example: `orders` has 12 partitions → run up to 12 `order-service` replicas for parallelism.
- **Key ordering**: Use a message key (e.g. `orderId`) so all events for the same entity go to one partition and stay ordered per partition.
- **Rebalancing**: When replicas change, Kafka rebalances. Use **cooperative sticky assignor** to minimize partition movement. Graceful shutdown (`preStop` sleep 15–25s) lets the consumer leave the group before the pod is killed, reducing rebalance thrash.

### Kafka consumer lag and HPA

- **Consumer lag** = produced messages not yet consumed. High lag means consumers are falling behind.
- **Custom metric HPA**: Expose consumer lag (e.g. via Kafka Lag Exporter or JMX → Prometheus). Prometheus Adapter exposes it as `custom.metrics.k8s.io`. HPA scales the consumer deployment when lag > threshold (e.g. 100).
- **order-service**: See `base/order-service/hpa-kafka-lag.yaml`. Scale up when lag is high; scale down with long stabilization (e.g. 600s) so lag stays low before reducing replicas.
- **Trade-off**: Scaling only on CPU/memory can lag behind real backlog; lag-based scaling reacts to queue depth but requires metrics pipeline.

---

## Failure Scenarios and Resilience

| Scenario | Mitigation |
|----------|------------|
| Single pod crash | Liveness/readiness probes; Deployment replaces pod; PDB keeps minimum available. |
| Node drain | PDB (e.g. minAvailable: 1) prevents eviction if it would break availability; anti-affinity spreads pods. |
| Kafka broker down | 3 brokers, replication factor 3, min.insync.replicas 2; one broker loss still allows writes. |
| Zookeeper node down | 3 nodes; quorum of 2; one node loss is tolerated. |
| PostgreSQL primary down | repmgr (Bitnami) or Patroni can promote a replica; update `postgres-primary` Service to point to new primary (manual or operator). |
| Redis master down | With Sentinel, failover to replica; without Sentinel, redis-master points to redis-0 – single point of failure until manual fix. |
| AZ failure | TopologySpreadConstraints and pod anti-affinity spread workloads across zones; multi-AZ control plane (EKS) for API server. |

---

## Rolling Updates and Zero-Downtime

- **Strategy**: `RollingUpdate` with `maxSurge: 1`, `maxUnavailable: 0` so a new pod is ready before an old one is removed.
- **Graceful shutdown**: `terminationGracePeriodSeconds` (30–60s) and `preStop` sleep (15–25s) allow in-flight requests and Kafka consumer `leave group` to complete before SIGKILL.
- **Readiness**: New pod gets traffic only after readiness probe passes; avoids 5xx during rollout.
- **Zero-downtime**: Combined with multiple replicas and PDB, rolling updates are zero-downtime for stateless services. Stateful (Kafka, DB) use their own procedures (e.g. broker rolling restart, DB failover).

---

## Multi-AZ Deployment

- **Pods**: `topologySpreadConstraints` with `topology.kubernetes.io/zone` and `whenUnsatisfiable: ScheduleAnyway` (or `Required` in prod) spread pods across zones.
- **Pod anti-affinity**: `kubernetes.io/hostname` and zone reduce single-node/single-zone impact.
- **Storage**: Use a StorageClass that provisions volumes in the same AZ as the pod (e.g. EBS with `volumeBindingMode: WaitForFirstConsumer`).
- **Kafka**: Brokers on different nodes/zones; replication factor 3 across brokers so one AZ can be lost and the cluster still has two in-sync replicas per partition.
- **EKS**: Create node groups per AZ; use PodDisruptionBudgets and consider spot for non-critical workloads.

---

## Kafka: How It Scales

- **Brokers**: Add more brokers (e.g. scale StatefulSet to 5); new topics can use more replicas and spread partitions across brokers. Existing topic partition count is fixed unless you increase partitions (careful with keys and ordering).
- **Throughput**: More partitions → more parallelism for producers and consumers; partition count should be ≥ max consumers you want in a group and aligned with expected throughput.
- **Replication**: Replication factor 3 and min.insync.replicas 2 ensure durability and availability when one broker is down.
- **Partitioning strategy**: Orders topic keyed by `orderId` so all events for one order go to one partition (ordering per order). Enough partitions (e.g. 12) for consumer parallelism and future growth.

---

## Database Failover Flow (PostgreSQL)

- **Option 2 (StatefulSet + repmgr)**: Primary is typically `postgres-0`; replicas stream from it. If primary fails:
  1. repmgr (or operator) promotes a replica to primary.
  2. Update Service `postgres-primary` selector to point to the new primary pod (e.g. `statefulset.kubernetes.io/pod-name: postgres-1`), or use a label that repmgr sets on the primary.
  3. Applications reconnect to `postgres-primary` and continue.
- **Option 1 (Patroni)**: Patroni manages primary election and updates a leader endpoint; point `postgres-primary` to that endpoint so no manual selector update is needed.
- **Backup**: CronJob runs daily pg_dump; in production, stream backups to S3/GCS and test restore regularly.

---

## How to Run Locally (kind / minikube)

### Prerequisites

- Docker, kubectl, kind or minikube, kustomize

### kind

```bash
kind create cluster --name food-delivery
kubectl cluster-info --context kind-food-delivery
# Ensure default StorageClass (kind usually has one)
kubectl get storageclass
# Build and load images (example for one service)
docker build -t food-delivery/api-gateway:dev ./api-gateway
kind load docker-image food-delivery/api-gateway:dev --name food-delivery
# Deploy
kubectl apply -k k8s/overlays/dev
# Wait for pods
kubectl get pods -n food-delivery -w
# Port-forward API
kubectl port-forward -n food-delivery svc/api-gateway 8080:8080
```

### minikube

```bash
minikube start --cpus=4 --memory=8192
minikube addons enable ingress
minikube addons enable default-storageclass
eval $(minikube docker-env)
docker build -t food-delivery/api-gateway:dev ./api-gateway
# Repeat for other services or use a script
kubectl apply -k k8s/overlays/dev
kubectl port-forward -n food-delivery svc/api-gateway 8080:8080
```

### Dev overlay notes

- Dev overlay uses 1 replica per service and may use 1 Kafka broker and 1 Zookeeper for resource savings; sufficient for local testing, not for HA.

---

## How to Deploy to AWS EKS

1. **Cluster and node groups**
   - Create EKS cluster (e.g. `eksctl` or Terraform) with node groups in at least 2 AZs.
   - Install EBS CSI driver and (optional) EFS for shared storage if needed.

2. **Storage**
   - Default gp3 StorageClass is fine; for Kafka/PostgreSQL use `volumeBindingMode: WaitForFirstConsumer` so PVCs bind in the correct AZ.

3. **Apply manifests**
   ```bash
   aws eks update-kubeconfig --name <cluster-name> --region <region>
   kubectl apply -k k8s/overlays/prod
   ```

4. **Ingress and TLS**
   - Install NGINX Ingress Controller (e.g. Helm or EKS docs).
   - Install cert-manager and create ClusterIssuer (see `k8s/ingress/cert-manager-issuer.yaml`).
   - Point DNS (e.g. Route53) for `api.food-delivery.example.com` to the Ingress LB.

5. **Secrets**
   - Replace placeholder secrets (DB passwords, JWT, API keys) with real values (e.g. Sealed Secrets, External Secrets, or AWS Secrets Manager integration).

6. **Images**
   - Build and push to ECR (or another registry). Set image pull secrets if using private registry.
   - Override image tags in overlay or Helm values (e.g. from CI/CD).

7. **Observability**
   - Prometheus/Grafana/Jaeger are in `observability/`. Optionally use Prometheus Operator and ServiceMonitor (see `observability/prometheus/servicemonitor.yaml`).

---

## Trade-offs

| Decision | Trade-off |
|----------|-----------|
| Kafka on StatefulSet (no Strimzi) | Simpler stack, no CRD; topic creation via Job or manual; no automatic rebalance tuning. |
| PostgreSQL repmgr vs Patroni | repmgr is simpler; Patroni gives automated failover and better integration with load balancer. |
| Redis single master vs Sentinel/Cluster | Single master is simple; Sentinel adds HA with failover; Cluster adds sharding and more ops complexity. |
| HPA on CPU/memory only | Easy; may lag behind message backlog; add Kafka lag metric for consumer scaling. |
| NetworkPolicies default-deny | Improves security; requires explicit allow rules and testing. |
| Single namespace for apps vs multi | Single (food-delivery) keeps wiring simple; multi-namespace improves isolation and RBAC granularity. |

---

## Image Versioning Strategy

- **Tags**: Use semantic version or Git SHA (e.g. `1.0.0`, `abc1234`). Avoid `latest` in production.
- **CI/CD**: Build on push/PR; tag with branch or SHA; on release, tag with version and deploy to staging then prod.
- **Overlays**: Dev uses `dev` tag; staging uses `staging` or release tag; prod uses pinned version (e.g. `1.0.0`).

---

## Quick Reference

| Action | Command |
|--------|--------|
| Build overlay | `kubectl kustomize k8s/overlays/prod` |
| Apply overlay | `kubectl apply -k k8s/overlays/prod` |
| Rollout status | `kubectl rollout status deployment/api-gateway -n food-delivery` |
| List topics (from Kafka pod) | `kafka-topics --bootstrap-server kafka-bootstrap:9092 --list` |
| Consumer groups | `kafka-consumer-groups --bootstrap-server kafka-bootstrap:9092 --list` |
| Consumer lag | `kafka-consumer-groups --bootstrap-server kafka-bootstrap:9092 --describe --group <group>` |
