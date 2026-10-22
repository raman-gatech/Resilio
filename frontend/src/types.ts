export type WorkflowStatus =
  | "PENDING"
  | "RUNNING"
  | "SUCCEEDED"
  | "FAILED"
  | "CANCEL_REQUESTED"
  | "CANCELLED";

export type TaskStatus =
  | "BLOCKED"
  | "READY"
  | "QUEUED"
  | "RUNNING"
  | "RETRY_WAIT"
  | "SUCCEEDED"
  | "FAILED"
  | "DEAD_LETTER"
  | "CANCEL_REQUESTED"
  | "CANCELLED";

export type WorkerStatus = "ONLINE" | "DRAINING" | "OFFLINE" | "DEAD";

export interface DagAnalysis {
  task_count: number;
  dependency_count: number;
  maximum_parallelism: number;
  topological_order: string[];
}

export interface TaskDefinition {
  id: string;
  handler: string;
  depends_on: string[];
  timeout_seconds: number;
  max_attempts: number;
  retry_base_seconds: number;
  retry_max_seconds: number;
  retry_jitter_ratio: number;
  priority: number;
  configuration: Record<string, unknown>;
}

export interface WorkflowDefinition {
  id: string;
  name: string;
  version: number;
  description: string | null;
  tasks: TaskDefinition[];
  analysis: DagAnalysis;
  created_at: string;
}

export interface WorkflowDefinitionSummary {
  id: string;
  name: string;
  version: number;
  description: string | null;
  task_count: number;
  created_at: string;
}

export interface WorkflowRun {
  workflow_run_id: string;
  workflow_definition_id: string;
  definition_version: number;
  tenant_id: string;
  status: WorkflowStatus;
  input: Record<string, unknown>;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
}

export interface WorkflowRunSummary extends WorkflowRun {
  definition_name: string;
  task_count: number;
  completed_task_count: number;
  active_task_count: number;
  failed_task_count: number;
}

export interface TaskRun {
  task_run_id: string;
  task_key: string;
  status: TaskStatus;
  priority: number;
  remaining_dependencies: number;
  attempt_count: number;
  max_attempts: number;
  assigned_worker_id: string | null;
  lease_expires_at: string | null;
  next_retry_at: string | null;
  error: Record<string, unknown> | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
}

export interface TaskAttempt {
  id: string;
  task_run_id: string;
  attempt_number: number;
  worker_id: string | null;
  status: string;
  started_at: string;
  completed_at: string | null;
  retryable: boolean | null;
  output: Record<string, unknown> | null;
  error: Record<string, unknown> | null;
}

export interface ExecutionEvent {
  id: string;
  workflow_run_id: string;
  task_run_id: string | null;
  sequence: number;
  event_type: string;
  metadata: Record<string, unknown>;
  timestamp: string;
}

export interface LiveEventEnvelope {
  schema_version: string;
  type: "execution_event";
  event: ExecutionEvent;
}

export interface Worker {
  id: string;
  hostname: string;
  status: WorkerStatus;
  registered_at: string;
  last_heartbeat_at: string;
  capacity: number;
  active_tasks: number;
  completed_tasks: number;
  failed_tasks: number;
  metadata: Record<string, unknown>;
}

export interface WorkerDetail extends Worker {
  current_tasks: Array<{
    task_run_id: string;
    workflow_run_id: string;
    task_key: string;
    status: TaskStatus;
    attempt_count: number;
    lease_expires_at: string | null;
  }>;
}

export interface DeadLetterTask {
  task_run_id: string;
  workflow_run_id: string;
  task_key: string;
  attempt_count: number;
  max_attempts: number;
  error: Record<string, unknown> | null;
  completed_at: string | null;
}

export interface OperationsSummary {
  running_workflows: number;
  queued_tasks: number;
  active_workers: number;
  failed_tasks: number;
  tasks_per_second: number;
  scheduling_latency_p95_ms: number | null;
  retry_count: number;
  queue_depth: number;
  total_workflows: number;
  total_tasks: number;
  generated_at: string;
  activity: Array<{
    timestamp: string;
    queued: number;
    completed: number;
    failed: number;
  }>;
}
