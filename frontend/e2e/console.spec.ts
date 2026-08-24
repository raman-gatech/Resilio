import { expect, test, type Page } from "@playwright/test";

const runId = "11111111-1111-4111-8111-111111111111";
const definitionId = "22222222-2222-4222-8222-222222222222";
const workerId = "44444444-4444-4444-8444-444444444444";
const taskId = "55555555-5555-4555-8555-555555555555";
const run = { workflow_run_id: runId, workflow_definition_id: definitionId, definition_version: 1, definition_name: "checkout_pipeline", tenant_id: "33333333-3333-4333-8333-333333333333", status: "RUNNING", input: {}, created_at: "2026-08-23T12:00:00Z", started_at: "2026-08-23T12:00:00Z", finished_at: null, task_count: 2, completed_task_count: 1, active_task_count: 1, failed_task_count: 0 };
const worker = { id: workerId, hostname: "worker-01", status: "ONLINE", registered_at: "2026-08-23T11:00:00Z", last_heartbeat_at: "2026-08-23T12:00:00Z", capacity: 4, active_tasks: 1, completed_tasks: 142, failed_tasks: 2, metadata: { zone: "local" } };
const task = { task_run_id: taskId, task_key: "payment", status: "RUNNING", priority: 20, remaining_dependencies: 0, attempt_count: 1, max_attempts: 3, assigned_worker_id: workerId, lease_expires_at: "2026-08-23T12:01:00Z", next_retry_at: null, error: null, started_at: "2026-08-23T12:00:01Z", completed_at: null, created_at: "2026-08-23T12:00:00Z" };

async function stubApi(page: Page) {
  await page.route("**/api/**", async (route) => {
    const path = new URL(route.request().url()).pathname.replace(/^\/api/, "");
    let body: unknown;
    if (path === "/v1/operations/summary") body = { running_workflows: 1, queued_tasks: 2, active_workers: 1, failed_tasks: 0, tasks_per_second: 0.5, scheduling_latency_p95_ms: 31, retry_count: 1, queue_depth: 2, total_workflows: 3, total_tasks: 8, generated_at: "2026-08-23T12:00:00Z", activity: Array.from({ length: 12 }, (_, index) => ({ timestamp: new Date(Date.UTC(2026, 7, 23, 11, index * 5)).toISOString(), queued: index, completed: index, failed: 0 })) };
    else if (path === "/v1/workflow-runs") body = [run];
    else if (path === `/v1/workflow-runs/${runId}`) body = run;
    else if (path === `/v1/workflow-runs/${runId}/tasks`) body = [{ ...task, task_run_id: "66666666-6666-4666-8666-666666666666", task_key: "validate", status: "SUCCEEDED", assigned_worker_id: null, completed_at: "2026-08-23T12:00:01Z" }, task];
    else if (path === `/v1/workflow-runs/${runId}/events`) body = [{ id: "77777777-7777-4777-8777-777777777777", workflow_run_id: runId, task_run_id: taskId, sequence: 4, event_type: "TASK_CLAIMED", metadata: { task_key: "payment", worker_id: workerId }, timestamp: "2026-08-23T12:00:01Z" }];
    else if (path === `/v1/workflow-definitions/${definitionId}`) body = { id: definitionId, name: "checkout_pipeline", version: 1, description: "Checkout", tasks: [{ id: "validate", handler: "noop", depends_on: [], timeout_seconds: 300, max_attempts: 3, retry_base_seconds: 2, retry_max_seconds: 300, retry_jitter_ratio: 0.2, priority: 0, configuration: {} }, { id: "payment", handler: "echo", depends_on: ["validate"], timeout_seconds: 300, max_attempts: 3, retry_base_seconds: 2, retry_max_seconds: 300, retry_jitter_ratio: 0.2, priority: 20, configuration: {} }], analysis: { task_count: 2, dependency_count: 1, maximum_parallelism: 1, topological_order: ["validate", "payment"] }, created_at: "2026-08-23T11:59:00Z" };
    else if (path === `/v1/task-runs/${taskId}/attempts`) body = [{ id: "88888888-8888-4888-8888-888888888888", task_run_id: taskId, attempt_number: 1, worker_id: workerId, status: "RUNNING", started_at: "2026-08-23T12:00:01Z", completed_at: null, retryable: null, output: null, error: null }];
    else if (path === "/v1/workers") body = [worker];
    else if (path === `/v1/workers/${workerId}`) body = { ...worker, current_tasks: [{ task_run_id: taskId, workflow_run_id: runId, task_key: "payment", status: "RUNNING", attempt_count: 1, lease_expires_at: "2026-08-23T12:01:00Z" }] };
    else if (path === "/v1/dead-letter-tasks") body = [];
    else return route.fulfill({ status: 404, contentType: "application/json", body: JSON.stringify({ detail: { message: `No fixture for ${path}` } }) });
    return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
  });
}

test.beforeEach(async ({ page }) => stubApi(page));

test("operator moves from overview to a task attempt", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Operations overview" })).toBeVisible();
  await page.getByRole("link", { name: /checkout_pipeline/i }).click();
  await expect(page.getByRole("heading", { name: "Event timeline" })).toBeVisible();
  await page.getByRole("button", { name: /payment/i }).click();
  await expect(page.getByRole("heading", { name: "payment" })).toBeVisible();
  await expect(page.getByText("Attempt 1")).toBeVisible();
});

test("worker detail exposes assigned workflow", async ({ page }) => {
  await page.goto("/workers");
  await page.getByRole("link", { name: /worker-01/i }).click();
  await expect(page.getByRole("heading", { name: "Current tasks" })).toBeVisible();
  await expect(page.getByRole("link", { name: runId.slice(0, 8) })).toHaveAttribute("href", `/workflows/${runId}`);
});

test("mobile navigation and create form remain within the viewport", async ({ page }, testInfo) => {
  if (testInfo.project.name !== "mobile") await page.setViewportSize({ width: 412, height: 820 });
  await page.goto("/");
  await page.getByRole("button", { name: "Open navigation" }).click();
  await page.getByRole("navigation", { name: "Primary navigation" }).getByRole("link", { name: "Create workflow" }).click();
  await expect(page.getByRole("heading", { name: "Create workflow" })).toBeVisible();
  await page.getByRole("button", { name: "Validate DAG" }).click();
  await expect(page.getByRole("status")).toContainText("Valid DAG");
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
  expect(overflow).toBeLessThanOrEqual(1);
});
