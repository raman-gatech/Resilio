import { afterEach, expect, test, vi } from "vitest";

import { api } from "./api";

afterEach(() => vi.restoreAllMocks());

test("submission preserves the API payload and idempotency header", async () => {
  const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify({ workflow_run_id: "run-1" }), {
      status: 201,
      headers: { "content-type": "application/json" },
    }),
  );
  const payload = { workflow_definition_id: "definition-1", tenant_id: "tenant-1", input: {} };

  await api.startRun(payload, "console-key");

  expect(fetchMock).toHaveBeenCalledOnce();
  const [url, init] = fetchMock.mock.calls[0];
  expect(url).toBe("/api/v1/workflow-runs");
  expect(init?.method).toBe("POST");
  expect(init?.headers).toMatchObject({ "Idempotency-Key": "console-key", "content-type": "application/json" });
  expect(JSON.parse(String(init?.body))).toEqual(payload);
});

test("API errors expose the durable backend message", async () => {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify({ detail: { message: "Global active-task limit would be exceeded" } }), {
      status: 429,
      headers: { "content-type": "application/json" },
    }),
  );

  await expect(api.startRun({})).rejects.toEqual(
    expect.objectContaining({ status: 429, message: "Global active-task limit would be exceeded" }),
  );
});
