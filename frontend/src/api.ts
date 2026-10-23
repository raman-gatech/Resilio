import type {
  DeadLetterTask,
  ExecutionEvent,
  LiveEventEnvelope,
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

function configuredApiKey(): string | undefined {
  const envKey = import.meta.env.VITE_API_KEY as string | undefined;
  if (envKey) return envKey;
  if (typeof window !== "undefined" && window.localStorage) {
    return window.localStorage.getItem("resilio_api_key") ?? undefined;
  }
  return undefined;
}

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const apiKey = configuredApiKey();
  const response = await fetch(`${apiBaseUrl}${path}`, {
    ...init,
    headers: {
      ...(init?.body ? { "content-type": "application/json" } : {}),
      ...(apiKey ? { "X-API-Key": apiKey } : {}),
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

export function eventsWebSocketUrl(workflowRunId?: string): string {
  const origin =
    typeof window !== "undefined" ? window.location.origin : "http://localhost:3000";
  const resolvedBase = new URL(apiBaseUrl, origin);
  resolvedBase.protocol = resolvedBase.protocol === "https:" ? "wss:" : "ws:";
  const basePath = resolvedBase.pathname.replace(/\/$/, "");
  resolvedBase.pathname = `${basePath}/v1/events`;
  if (workflowRunId) {
    resolvedBase.searchParams.set("workflow_run_id", workflowRunId);
  }
  const apiKey = configuredApiKey();
  if (apiKey) {
    resolvedBase.searchParams.set("api_key", apiKey);
  }
  return resolvedBase.toString();
}

export function subscribeEvents(options: {
  workflowRunId?: string;
  onEvent: (envelope: LiveEventEnvelope) => void;
  onReconnect?: () => void;
}): () => void {
  if (typeof WebSocket === "undefined" || import.meta.env.MODE === "test") {
    return () => {};
  }
  let closed = false;
  let socket: WebSocket | null = null;
  let reconnectTimer: number | undefined;
  let attempt = 0;

  const connect = () => {
    if (closed) return;
    try {
      socket = new WebSocket(eventsWebSocketUrl(options.workflowRunId));
    } catch {
      return;
    }
    socket.onopen = () => {
      if (attempt > 0) {
        options.onReconnect?.();
      }
      attempt = 0;
    };
    socket.onmessage = (message) => {
      try {
        const parsed = JSON.parse(String(message.data)) as LiveEventEnvelope;
        if (parsed.type === "execution_event" && parsed.event) {
          options.onEvent(parsed);
        }
      } catch {
        // Ignore malformed messages without dropping the stream.
      }
    };
    socket.onclose = () => {
      if (closed) return;
      attempt += 1;
      const delayMs = Math.min(5000, 250 * 2 ** Math.min(attempt, 4));
      reconnectTimer = window.setTimeout(connect, delayMs);
    };
  };

  connect();
  return () => {
    closed = true;
    if (reconnectTimer !== undefined) window.clearTimeout(reconnectTimer);
    socket?.close();
  };
}

export const api = {
  health: () => request<{ status: string }>("/health"),
  summary: () => request<OperationsSummary>("/v1/operations/summary"),
  triggerDemoBurst: (runsPerTemplate = 2) =>
    request<{ workflow_runs_created: number; total_tasks_created: number; workflow_run_ids: string[] }>(
      "/v1/operations/demo-burst",
      {
        method: "POST",
        body: JSON.stringify({ runs_per_template: runsPerTemplate }),
      },
    ),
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
