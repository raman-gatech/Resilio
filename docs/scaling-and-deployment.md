# High-Concurrency Scaling & AWS Cloud Deployment

This document details how Resilio scales to handle high concurrent user traffic, multi-tenant workflow bursts, and horizontal worker fleets, as well as how to deploy a live shareable environment on AWS.

---

## 1. High-Concurrency Engineering Design

### 1.1 Coalesced WebSocket Event Fan-Out (`EventStreamHub`)
A naive WebSocket implementation runs one PostgreSQL polling loop per connected browser tab. At $N = 1{,}000$ concurrent dashboard viewers with a $250\text{ ms}$ poll interval, that would generate $4{,}000\text{ QPS}$ of redundant read load on PostgreSQL.

Resilio's [`EventStreamHub`](../backend/src/resilio/api/events.py) coalesces all live global subscribers onto a **single PostgreSQL poll loop per API worker** and fans out serialized [`LiveEventEnvelope`](../backend/src/resilio/workflow/contracts.py) messages in-memory across bounded per-client `asyncio.Queue(maxsize=256)` buffers:
- **Database read load is $O(1)$** with respect to the number of connected WebSocket clients per API replica.
- **Slow-consumer isolation:** If a browser client stalls on a slow network, its bounded 256-event queue drops the oldest buffered frame rather than blocking other connected users or exhausting API memory.
- **Zero idle overhead:** When the last subscriber disconnects, the background poller task cancels immediately.

### 1.2 Lock-Free Heartbeats & $O(1)$ Workflow Completion
High-concurrency workflow engines frequently bottleneck on row-level lock contention inside a single large DAG:
- **Lock-free parent reads on heartbeats:** [`TaskExecutionService.heartbeat_task`](../backend/src/resilio/workflow/execution.py) locks only the specific `TaskRun` and `Worker` rows (`FOR UPDATE`), reading `WorkflowRun` without an exclusive lock so dozens of sibling tasks in a fan-out DAG can heartbeat concurrently without serializing on the parent workflow row.
- **$O(1)$ completion counter (`WorkflowRun.remaining_tasks`):** Instead of running `SELECT COUNT(*) FROM task_runs WHERE workflow_run_id = ...` on every task completion, `WorkflowRun.remaining_tasks` tracks remaining tasks atomically (including runtime dynamic fan-out additions and saga compensations).

### 1.3 Connection Pool Tuning & Multi-Worker APIs
[`Database`](../backend/src/resilio/db/session.py) exposes configurable `asyncpg` connection pool parameters via environment variables:
- `RESILIO_DATABASE_POOL_SIZE` (default `20`)
- `RESILIO_DATABASE_MAX_OVERFLOW` (default `20`)
- `RESILIO_DATABASE_POOL_RECYCLE_SECONDS` (default `1800`)
- `RESILIO_DATABASE_POOL_TIMEOUT_SECONDS` (default `30.0`)

Combined with `pool_pre_ping=True`, API and worker containers survive RDS failovers and scale horizontally behind AWS RDS Proxy or PgBouncer.

### 1.4 Contention-Free Horizontal Worker & Scheduler Scaling
- **Schedulers:** Multiple scheduler replicas coordinate through `FOR UPDATE SKIP LOCKED` on `task_runs` and deterministic lock ordering (`WorkflowRun.id` $\rightarrow$ `TaskRun.id` $\rightarrow$ `TenantQuota.tenant_id`).
- **Workers:** Redis Streams consumer groups (`XREADGROUP` + `XAUTOCLAIM`) distribute dispatch hints across $N$ worker replicas, while PostgreSQL conditional `QUEUED -> RUNNING` transitions with cryptographic `lease_token` fencing guarantee at-most-once active ownership per lease epoch.

---

## 2. AWS Cloud Deployment Options

Resilio provides **two production AWS deployment stacks** under [`deploy/aws/`](../deploy/aws/):

### Option A: 24/7 Live Shareable AWS Stack (`deploy/aws/ec2-live/`)
Designed for keeping a **live public URL running 24/7 on your resume/portfolio** at minimal cost (`t3.small` / Free-Tier eligible EC2 + Elastic IP + Caddy reverse proxy + multi-replica worker fleet + automatic demo workload seeding).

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

### Option B: Enterprise AWS ECS Fargate + RDS + ElastiCache (`deploy/aws/terraform-ecs/`)
Designed for production cloud-native horizontal scaling:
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

