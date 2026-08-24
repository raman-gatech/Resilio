import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import axe from "axe-core";
import { MemoryRouter } from "react-router-dom";
import { afterEach, expect, test, vi } from "vitest";

import { App } from "./App";

const run = {
  workflow_run_id: "11111111-1111-4111-8111-111111111111",
  workflow_definition_id: "22222222-2222-4222-8222-222222222222",
  definition_version: 3,
  definition_name: "checkout_pipeline",
  tenant_id: "33333333-3333-4333-8333-333333333333",
  status: "RUNNING",
  input: { order_id: "order-123" },
  created_at: "2026-08-23T12:00:00Z",
  started_at: "2026-08-23T12:00:00Z",
  finished_at: null,
  task_count: 2,
  completed_task_count: 1,
  active_task_count: 1,
  failed_task_count: 0,
};

const worker = {
  id: "44444444-4444-4444-8444-444444444444",
  hostname: "worker-01",
  status: "ONLINE",
  registered_at: "2026-08-23T11:00:00Z",
  last_heartbeat_at: new Date().toISOString(),
  capacity: 4,
  active_tasks: 1,
  completed_tasks: 142,
  failed_tasks: 2,
  metadata: { zone: "local" },
};

const summary = {
  running_workflows: 1,
  queued_tasks: 4,
  active_workers: 1,
  failed_tasks: 2,
  tasks_per_second: 1.25,
  scheduling_latency_p95_ms: 42.5,
  retry_count: 3,
  queue_depth: 4,
  total_workflows: 12,
  total_tasks: 48,
  generated_at: "2026-08-23T12:00:00Z",
  activity: Array.from({ length: 12 }, (_, index) => ({
    timestamp: new Date(Date.UTC(2026, 7, 23, 11, index * 5)).toISOString(),
    queued: index,
    completed: Math.max(0, index - 1),
    failed: 0,
  })),
};

function response(body: unknown, status = 200): Promise<Response> {
  return Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }));
}

function mockConsoleApi() {
  return vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
    const path = String(input).replace(/^\/api/, "");
    if (path.startsWith("/v1/operations/summary")) return response(summary);
    if (path.startsWith("/v1/workflow-runs?")) return response([run]);
    if (path === "/v1/workers") return response([worker]);
    return response({ detail: { message: `Unhandled test route ${path}` } }, 404);
  });
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

test("renders measured operations and recent workflow state", async () => {
  mockConsoleApi();
  render(<MemoryRouter><App /></MemoryRouter>);

  expect(await screen.findByRole("heading", { name: "Operations overview" })).toBeInTheDocument();
  expect(screen.getByText("Running workflows")).toBeInTheDocument();
  expect(screen.getByText("1.25 tasks/s")).toBeInTheDocument();
  expect(screen.getByRole("link", { name: /checkout_pipeline/i })).toHaveAttribute("href", `/workflows/${run.workflow_run_id}`);
  expect(screen.getByText("worker-01")).toBeInTheDocument();
});

test("navigates to the searchable workflow collection", async () => {
  mockConsoleApi();
  const user = userEvent.setup();
  render(<MemoryRouter><App /></MemoryRouter>);

  await user.click(await screen.findByRole("link", { name: "Workflows" }));
  expect(await screen.findByRole("heading", { name: "Workflows" })).toBeInTheDocument();
  const search = screen.getByPlaceholderText("Search name, run, or tenant");
  await user.type(search, "missing");
  expect(screen.getByText("No matching workflows")).toBeInTheDocument();
  await user.clear(search);
  expect(screen.getByText("checkout_pipeline")).toBeInTheDocument();
});

test("validates the workflow document before submission", async () => {
  const user = userEvent.setup();
  render(<MemoryRouter initialEntries={["/create"]}><App /></MemoryRouter>);

  const editor = await screen.findByLabelText("Definition document");
  fireEvent.change(editor, { target: { value: '{"name":"broken","tasks":[{"id":"a","handler":"noop","depends_on":["missing"]}]}' } });
  await user.click(screen.getByRole("button", { name: "Validate DAG" }));
  expect(screen.getByRole("alert")).toHaveTextContent("depends on unknown task missing");

  fireEvent.change(editor, { target: { value: '{"name":"valid","tasks":[{"id":"a","handler":"noop"}]}' } });
  await user.click(screen.getByRole("button", { name: "Validate DAG" }));
  expect(screen.getByRole("status")).toHaveTextContent("Valid DAG");
  expect(screen.getAllByText("1", { selector: ".analysis-strip strong" })).toHaveLength(2);
});

test("dashboard has no serious automated accessibility violations", async () => {
  mockConsoleApi();
  const { container } = render(<MemoryRouter><App /></MemoryRouter>);
  await screen.findByRole("heading", { name: "Operations overview" });
  await waitFor(() => expect(screen.getByText("checkout_pipeline")).toBeInTheDocument());
  const result = await axe.run(container, { rules: { "color-contrast": { enabled: false } } });
  expect(result.violations.filter((violation) => violation.impact === "critical" || violation.impact === "serious")).toEqual([]);
});
