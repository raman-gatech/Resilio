# Scaling considerations and deployment templates

This document describes implementation choices and optional deployment templates. It is not evidence of production capacity or a tested RDS failover guarantee.

---

## 1. High-Concurrency Engineering Design

### 1.1 Coalesced WebSocket Event Fan-Out (`EventStreamHub`)
A naive WebSocket implementation runs one PostgreSQL polling loop per connected browser tab. At $N = 1{,}000$ concurrent dashboard viewers with a $250\text{ ms}$ poll interval, that would generate $4{,}000\text{ QPS}$ of redundant read load on PostgreSQL.

Resilio's [`EventStreamHub`](../backend/src/resilio/api/events.py) coalesces all live global subscribers onto a **single PostgreSQL poll loop per API worker** and fans out serialized [`LiveEventEnvelope`](../backend/src/resilio/workflow/contracts.py) messages in-memory across bounded per-client `asyncio.Queue(maxsize=256)` buffers:
- **Database read load is $O(1)$** with respect to the number of connected WebSocket clients per API replica.
- **Slow-consumer isolation:** If a browser client stalls on a slow network, its bounded 256-event queue drops the oldest buffered frame rather than blocking other connected users or exhausting API memory.
- **Zero idle overhead:** When the last subscriber disconnects, the background poller task cancels immediately.

### 1.2 Workflow locking and completion counters
High-concurrency workflow engines frequently bottleneck on row-level lock contention inside a single large DAG:
- Task heartbeats and state-changing execution paths lock workflow, then task,
  then worker to maintain a consistent order during failure and cancellation.
  This serializes sibling heartbeats and can limit wide-workflow throughput.
- Normal success updates the remaining-task counter without a full task count.
  This does not make the entire completion transaction O(1): dependency
  activation, events, and fan-out add work. The rare failed-workflow path
  recounts compensation and checks ordinary-task quiescence for correctness.

### 1.3 Connection Pool Tuning & Multi-Worker APIs
[`Database`](../backend/src/resilio/db/session.py) exposes configurable `asyncpg` connection pool parameters via environment variables:
- `RESILIO_DATABASE_POOL_SIZE` (default `20`)
- `RESILIO_DATABASE_MAX_OVERFLOW` (default `20`)
- `RESILIO_DATABASE_POOL_RECYCLE_SECONDS` (default `1800`)
- `RESILIO_DATABASE_POOL_TIMEOUT_SECONDS` (default `30.0`)

With `pool_pre_ping=True`, stale pooled connections are detected at checkout. Recovery of interrupted transactions and RDS failover still requires application retries and deployment testing.

### 1.4 Coordinated worker and scheduler scaling
- **Schedulers:** Multiple scheduler replicas coordinate through `FOR UPDATE SKIP LOCKED` on `task_runs` and deterministic lock ordering (`WorkflowRun.id` $\rightarrow$ `TaskRun.id` $\rightarrow$ `TenantQuota.tenant_id`).
- **Workers:** Redis Streams consumer groups (`XREADGROUP` + `XAUTOCLAIM`) distribute dispatch hints across $N$ worker replicas, while PostgreSQL conditional `QUEUED -> RUNNING` transitions with random UUID lease-token checks permit one current database owner per task. They do not prevent stale external side effects.

---

## 2. AWS Cloud Deployment Options

Resilio provides **two optional AWS deployment templates** under [`deploy/aws/`](../deploy/aws/):

### Option A: 24/7 Live Shareable AWS Stack (`deploy/aws/ec2-live/`)
Designed for keeping a **lightweight live demo environment running 24/7** at minimal cost (EC2, an Elastic IP, Caddy, workers, and automatic demo workload seeding; availability and cost depend on the account and region).

```bash
# Prerequisites: aws configure && brew install terraform
chmod +x deploy/aws/ec2-live/deploy.sh
./deploy/aws/ec2-live/deploy.sh
```

What it provisions automatically:
1. Ubuntu 24.04 LTS EC2 instance with GP3 storage and Elastic IP.
2. Caddy reverse proxy serving the React Operations Console (`/`), REST API (`/v1/*`), OpenAPI docs (`/docs`), and WebSocket stream (`WS /v1/events`) with automatic HTTPS when `domain_name` is supplied.
3. PostgreSQL 16 (tuned for `max_connections=300`), Redis 7 AOF, 2-worker Uvicorn API, Scheduler, Dispatcher, Retry Scheduler, Lease Reaper, and 3 distributed Worker replicas.
4. Automatically triggers `POST /v1/operations/demo-burst` on boot so visitors immediately see live DAGs, dynamic fan-out runs, and worker telemetry.

### Option B: AWS ECS Fargate + RDS + ElastiCache (`deploy/aws/terraform-ecs/`)
Template components for a managed deployment; validate security, quotas, cost, and failure recovery before use:
- **VPC & Networking:** Multi-AZ public subnets, Internet Gateway, and isolated security groups.
- **Application Load Balancer (ALB):** Path-based routing (`/v1/*`, `/docs`, `/ready` $\rightarrow$ API target group; `/*` $\rightarrow$ Frontend target group) with 300s idle timeout for WebSocket streams.
- **Managed Data Plane:** Amazon RDS PostgreSQL 16 with storage autoscaling + Amazon ElastiCache Redis 7.
- **Compute & Autoscaling:** ECS Fargate cluster with `aws_appautoscaling_policy` target-tracking CPU autoscaling (`min=2`, `max=10` API replicas; `min=3`, `max=24` Worker replicas).

```bash
cd deploy/aws/terraform-ecs
terraform init
terraform apply -var="db_password=YOUR_STRONG_PASSWORD"
```

### Option C: Kubernetes + Helm (`deploy/helm/resilio/`)
Includes `Deployment`, `Service`, `ConfigMap`, `HorizontalPodAutoscaler` ([`hpa.yaml`](../deploy/helm/resilio/templates/hpa.yaml)), and `PodDisruptionBudget` ([`pdb.yaml`](../deploy/helm/resilio/templates/pdb.yaml)):

```bash
helm upgrade --install resilio ./deploy/helm/resilio --namespace resilio --create-namespace
```

