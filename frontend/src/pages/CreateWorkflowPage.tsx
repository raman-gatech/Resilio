import { CheckCircle2, GitBranch, Play, Save } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router-dom";

import { api } from "../api";
import { PageHeader } from "../components/PageHeader";
import { WorkflowGraph } from "../components/WorkflowGraph";
import type { DagAnalysis, TaskDefinition } from "../types";

const starter = `{
  "name": "checkout_pipeline",
  "description": "Durable checkout orchestration",
  "tasks": [
    { "id": "validate", "handler": "noop" },
    { "id": "inventory", "handler": "sleep", "depends_on": ["validate"], "configuration": { "seconds": 2 } },
    { "id": "payment", "handler": "echo", "depends_on": ["validate"], "priority": 20 },
    { "id": "finalize", "handler": "noop", "depends_on": ["inventory", "payment"] }
  ]
}`;

interface ValidatedDocument {
  payload: { name: string; description?: string; tasks: Array<Record<string, unknown>> };
  tasks: TaskDefinition[];
  analysis: DagAnalysis;
}

function validateWorkflowDocument(source: string): ValidatedDocument {
  const parsed: unknown = JSON.parse(source);
  if (!parsed || typeof parsed !== "object") throw new Error("Workflow JSON must be an object");
  const payload = parsed as { name?: unknown; description?: unknown; tasks?: unknown };
  if (typeof payload.name !== "string" || !/^[A-Za-z][A-Za-z0-9_-]{0,119}$/.test(payload.name)) throw new Error("name must start with a letter and contain only letters, numbers, _ or -");
  if (!Array.isArray(payload.tasks) || payload.tasks.length === 0) throw new Error("tasks must be a non-empty array");
  const records = payload.tasks as Array<Record<string, unknown>>;
  const ids = records.map((task) => task.id);
  if (ids.some((id) => typeof id !== "string")) throw new Error("Every task needs a string id");
  const stringIds = ids as string[];
  if (new Set(stringIds).size !== stringIds.length) throw new Error("Task ids must be unique");
  const known = new Set(stringIds);
  const dependencies = new Map<string, string[]>();
  const tasks: TaskDefinition[] = records.map((task, index) => {
    if (typeof task.handler !== "string") throw new Error(`Task ${stringIds[index]} needs a string handler`);
    const dependsOn = task.depends_on === undefined ? [] : task.depends_on;
    if (!Array.isArray(dependsOn) || dependsOn.some((item) => typeof item !== "string")) throw new Error(`Task ${stringIds[index]} has invalid dependencies`);
    const typedDependencies = dependsOn as string[];
    typedDependencies.forEach((dependency) => { if (!known.has(dependency)) throw new Error(`Task ${stringIds[index]} depends on unknown task ${dependency}`); });
    dependencies.set(stringIds[index], typedDependencies);
    return { id: stringIds[index], handler: task.handler, depends_on: typedDependencies, timeout_seconds: Number(task.timeout_seconds ?? 300), max_attempts: Number(task.max_attempts ?? 3), retry_base_seconds: Number(task.retry_base_seconds ?? 2), retry_max_seconds: Number(task.retry_max_seconds ?? 300), retry_jitter_ratio: Number(task.retry_jitter_ratio ?? 0.2), priority: Number(task.priority ?? 0), configuration: (task.configuration as Record<string, unknown> | undefined) ?? {} };
  });
  const indegree = new Map(tasks.map((task) => [task.id, task.depends_on.length]));
  const children = new Map(tasks.map((task) => [task.id, [] as string[]]));
  dependencies.forEach((parents, child) => parents.forEach((parent) => children.get(parent)?.push(child)));
  let ready = tasks.filter((task) => indegree.get(task.id) === 0).map((task) => task.id);
  const order: string[] = [];
  let maximumParallelism = ready.length;
  while (ready.length) {
    const wave = ready;
    ready = [];
    maximumParallelism = Math.max(maximumParallelism, wave.length);
    wave.forEach((id) => {
      order.push(id);
      children.get(id)?.forEach((child) => {
        const remaining = (indegree.get(child) ?? 1) - 1;
        indegree.set(child, remaining);
        if (remaining === 0) ready.push(child);
      });
    });
  }
  if (order.length !== tasks.length) throw new Error("Workflow contains a dependency cycle");
  return { payload: { name: payload.name, ...(typeof payload.description === "string" ? { description: payload.description } : {}), tasks: records }, tasks, analysis: { task_count: tasks.length, dependency_count: tasks.reduce((total, task) => total + task.depends_on.length, 0), maximum_parallelism: maximumParallelism, topological_order: order } };
}

export function CreateWorkflowPage() {
  const [source, setSource] = useState(starter);
  const [tenantId, setTenantId] = useState<string>(() => crypto.randomUUID());
  const [input, setInput] = useState('{ "order_id": "order-123" }');
  const [idempotencyKey, setIdempotencyKey] = useState<string>(() => `console-${crypto.randomUUID()}`);
  const [validated, setValidated] = useState<ValidatedDocument | null>(null);
  const [message, setMessage] = useState<{ tone: "success" | "error"; text: string; runId?: string } | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const validate = () => {
    try { const result = validateWorkflowDocument(source); setValidated(result); setMessage({ tone: "success", text: "Valid DAG. The backend will perform authoritative validation on creation." }); return result; }
    catch (reason) { setValidated(null); setMessage({ tone: "error", text: reason instanceof Error ? reason.message : "Invalid workflow document" }); return null; }
  };
  const submit = async (run: boolean) => {
    const document = validate(); if (!document) return;
    setSubmitting(true);
    try {
      const definition = await api.createDefinition(document.payload);
      if (!run) { setMessage({ tone: "success", text: `Created ${definition.name} version ${definition.version}.` }); return; }
      const parsedInput = JSON.parse(input) as unknown;
      if (!parsedInput || typeof parsedInput !== "object" || Array.isArray(parsedInput)) throw new Error("Run input must be a JSON object");
      const workflow = await api.startRun({ workflow_definition_id: definition.id, tenant_id: tenantId, input: parsedInput }, idempotencyKey || undefined);
      setMessage({ tone: "success", text: "Workflow definition and durable run created.", runId: workflow.workflow_run_id });
    } catch (reason) { setMessage({ tone: "error", text: reason instanceof Error ? reason.message : "Submission failed" }); }
    finally { setSubmitting(false); }
  };
  return <><PageHeader eyebrow="Definition builder" title="Create workflow" description="Author JSON, validate the DAG locally, then let Resilio persist and execute it." /><div className="create-layout"><section className="panel editor-panel"><div className="panel-heading"><div><p className="eyebrow">Immutable definition</p><h2>Workflow JSON</h2></div><span>JSON</span></div><label className="field"><span>Definition document</span><textarea className="code-editor" value={source} onChange={(event) => { setSource(event.target.value); setValidated(null); }} spellCheck={false} /></label><div className="form-grid"><label className="field"><span>Tenant ID</span><input value={tenantId} onChange={(event) => setTenantId(event.target.value)} /></label><label className="field"><span>Idempotency key</span><input value={idempotencyKey} onChange={(event) => setIdempotencyKey(event.target.value)} /></label></div><label className="field"><span>Run input</span><textarea className="short-editor" value={input} onChange={(event) => setInput(event.target.value)} spellCheck={false} /></label>{message && <div className={`validation-message ${message.tone}`} role={message.tone === "error" ? "alert" : "status"}>{message.tone === "success" && <CheckCircle2 size={17} />}<span>{message.text}{message.runId && <> <Link to={`/workflows/${message.runId}`}>Open run</Link></>}</span></div>}<div className="editor-actions"><button className="button secondary" type="button" onClick={validate}><GitBranch size={16} />Validate DAG</button><button className="button secondary" type="button" disabled={submitting} onClick={() => void submit(false)}><Save size={16} />Create only</button><button className="button primary" type="button" disabled={submitting} onClick={() => void submit(true)}><Play size={16} />{submitting ? "Submitting…" : "Create & run"}</button></div></section><section className="panel preview-panel"><div className="panel-heading"><div><p className="eyebrow">Live preview</p><h2>Dependency graph</h2></div></div>{validated ? <><div className="analysis-strip"><span><strong>{validated.analysis.task_count}</strong> tasks</span><span><strong>{validated.analysis.dependency_count}</strong> dependencies</span><span><strong>{validated.analysis.maximum_parallelism}</strong> largest level</span></div><WorkflowGraph definitions={validated.tasks} /></> : <div className="preview-placeholder"><GitBranch /><strong>Validate to render the DAG</strong><span>The preview reflects dependencies and initial task readiness.</span></div>}</section></div></>;
}
