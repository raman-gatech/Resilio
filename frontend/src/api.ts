import type {
  DeadLetterTask,
  ExecutionEvent,
  OperationsSummary,
  TaskAttempt,
  TaskRun,
  Worker,
  WorkerDetail,
  WorkflowDefinition,
  WorkflowDefinitionSummary,
  WorkflowRun,
  WorkflowRunSummary,
} from "./types";

const apiBaseUrl = import.meta.env.VITE_API_BASE_URL ?? "/api";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${apiBaseUrl}${path}`, {
    ...init,
    headers: {
      ...(init?.body ? { "content-type": "application/json" } : {}),
      ...init?.headers,
    },
  });
  if (!response.ok) {
    let message = `Request failed with HTTP ${response.status}`;
    try {
      const body = (await response.json()) as { detail?: { message?: string } };
      message = body.detail?.message ?? message;
    } catch {
      // Preserve the stable fallback for non-JSON proxy errors.
    }
    throw new ApiError(message, response.status);
  }
  return (await response.json()) as T;
}

export const api = {
  health: () => request<{ status: string }>("/health"),
  summary: () => request<OperationsSummary>("/v1/operations/summary"),
  runs: () => request<WorkflowRunSummary[]>("/v1/workflow-runs?limit=100"),
  run: (id: string) => request<WorkflowRun>(`/v1/workflow-runs/${id}`),
  tasks: (id: string) => request<TaskRun[]>(`/v1/workflow-runs/${id}/tasks`),
  events: (id: string) => request<ExecutionEvent[]>(`/v1/workflow-runs/${id}/events`),
  cancelRun: (id: string) =>
    request<WorkflowRun>(`/v1/workflow-runs/${id}/cancel`, { method: "POST" }),
  definitions: () =>
    request<WorkflowDefinitionSummary[]>("/v1/workflow-definitions?limit=100"),
  definition: (id: string) =>
    request<WorkflowDefinition>(`/v1/workflow-definitions/${id}`),
  createDefinition: (payload: unknown) =>
    request<WorkflowDefinition>("/v1/workflow-definitions", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  startRun: (
    payload: unknown,
    idempotencyKey?: string,
  ) =>
    request<WorkflowRun>("/v1/workflow-runs", {
      method: "POST",
      headers: idempotencyKey ? { "Idempotency-Key": idempotencyKey } : undefined,
      body: JSON.stringify(payload),
    }),
  attempts: (taskRunId: string) =>
    request<TaskAttempt[]>(`/v1/task-runs/${taskRunId}/attempts`),
  workers: () => request<Worker[]>("/v1/workers"),
  worker: (id: string) => request<WorkerDetail>(`/v1/workers/${id}`),
  deadLetters: () => request<DeadLetterTask[]>("/v1/dead-letter-tasks"),
  retryDeadLetter: (taskRunId: string) =>
    request<WorkflowRun>(`/v1/dead-letter-tasks/${taskRunId}/retry`, { method: "POST" }),
};
