import { Ban, ChevronLeft, Copy, GitBranch, ListTree, RotateCw, X } from "lucide-react";
import { useCallback, useState } from "react";
import { Link, useParams } from "react-router-dom";

import { api } from "../api";
import { PageHeader } from "../components/PageHeader";
import { EmptyState, ErrorState, LoadingState } from "../components/States";
import { StatusBadge } from "../components/StatusBadge";
import { WorkflowGraph } from "../components/WorkflowGraph";
import { errorSummary, formatClock, formatDate, formatDuration, shortId } from "../format";
import type { TaskAttempt, TaskRun } from "../types";
import { useResource } from "../useResource";

export function WorkflowDetailPage() {
  const { runId = "" } = useParams();
  const load = useCallback(async () => {
    const run = await api.run(runId);
    const [definition, tasks, events] = await Promise.all([api.definition(run.workflow_definition_id), api.tasks(runId), api.events(runId)]);
    return { run, definition, tasks, events };
  }, [runId]);
  const { data, error, loading, refresh } = useResource(load, 2000, runId);
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);
  const [cancelling, setCancelling] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);

  if (loading && !data) return <LoadingState label="Loading workflow execution" />;
  if (error && !data) return <ErrorState message={error} retry={() => void refresh()} />;
  if (!data) return null;
  const { run, definition, tasks, events } = data;
  const selectedTask = tasks.find((task) => task.task_run_id === selectedTaskId) ?? null;
  const canCancel = run.status === "RUNNING" || run.status === "CANCEL_REQUESTED";
  const completed = tasks.filter((task) => ["SUCCEEDED", "CANCELLED"].includes(task.status)).length;
  const cancel = async () => {
    setCancelling(true);
    setActionError(null);
    try { await api.cancelRun(runId); await refresh(); } catch (reason) { setActionError(reason instanceof Error ? reason.message : "Cancellation failed"); } finally { setCancelling(false); }
  };

  return (
    <>
      <Link className="back-link" to="/workflows"><ChevronLeft size={15} />All workflows</Link>
      <PageHeader eyebrow={`${definition.name} · version ${run.definition_version}`} title={shortId(run.workflow_run_id)} description={`Tenant ${run.tenant_id}`} actions={<>{canCancel && <button className="button danger" disabled={cancelling || run.status === "CANCEL_REQUESTED"} onClick={() => void cancel()}><Ban size={16} />{run.status === "CANCEL_REQUESTED" ? "Cancellation requested" : cancelling ? "Cancelling…" : "Cancel run"}</button>}<button className="button secondary" onClick={() => void refresh()}><RotateCw size={15} />Refresh</button></>} />
      {actionError && <div className="inline-warning danger" role="alert">{actionError}</div>}
      <section className="run-summary panel">
        <div><span>Status</span><StatusBadge status={run.status} /></div>
        <div><span>Started</span><strong>{formatDate(run.started_at ?? run.created_at)}</strong></div>
        <div><span>Duration</span><strong>{formatDuration(run.started_at, run.finished_at)}</strong></div>
        <div><span>Progress</span><strong>{completed} / {tasks.length} tasks</strong></div>
        <div><span>Definition</span><Link to={`/create?definition=${definition.id}`}>{shortId(definition.id)} <Copy size={12} /></Link></div>
      </section>
      <div className="detail-layout">
        <section className="panel graph-panel">
          <div className="panel-heading"><div><p className="eyebrow"><GitBranch size={13} />Dependency graph</p><h2>{definition.analysis.task_count} tasks · {definition.analysis.maximum_parallelism} largest level</h2></div><span className="hint">Select a node to inspect it</span></div>
          <WorkflowGraph definitions={definition.tasks} runs={tasks} onTaskSelect={(task) => setSelectedTaskId(task.task_run_id)} />
        </section>
        <section className="panel timeline-panel">
          <div className="panel-heading"><div><p className="eyebrow"><ListTree size={13} />Durable history</p><h2>Event timeline</h2></div><span>{events.length} events</span></div>
          <ol className="timeline">{events.slice().reverse().map((event) => <li key={event.id}><time>{formatClock(event.timestamp)}</time><span className={`timeline-dot event-${event.event_type.toLowerCase()}`} /><div><strong>{event.event_type.replaceAll("_", " ")}</strong><span>{String(event.metadata.task_key ?? event.metadata.worker_id ?? `sequence ${event.sequence}`)}</span></div></li>)}</ol>
        </section>
      </div>
      <section className="panel task-list-panel">
        <div className="panel-heading"><div><p className="eyebrow">Current state</p><h2>Tasks</h2></div></div>
        <div className="task-grid">{tasks.map((task) => <button key={task.task_run_id} className="task-row" onClick={() => setSelectedTaskId(task.task_run_id)}><span className={`task-state-line state-${task.status.toLowerCase()}`} /><span><strong>{task.task_key}</strong><small>{task.assigned_worker_id ? `worker ${shortId(task.assigned_worker_id)}` : `${task.remaining_dependencies} dependencies remaining`}</small></span><StatusBadge status={task.status} /><span className="attempt-count">{task.attempt_count} / {task.max_attempts}</span></button>)}</div>
      </section>
      {selectedTask && <TaskDrawer task={selectedTask} onClose={() => setSelectedTaskId(null)} />}
    </>
  );
}

function TaskDrawer({ task, onClose }: { task: TaskRun; onClose: () => void }) {
  const load = useCallback(() => api.attempts(task.task_run_id), [task.task_run_id]);
  const { data: attempts, error, loading } = useResource<TaskAttempt[]>(load, 2000);
  return <div className="drawer-layer"><button className="drawer-scrim" aria-label="Close task details" onClick={onClose} /><aside className="task-drawer" aria-label={`Task ${task.task_key} details`}><header><div><p className="eyebrow">Task execution</p><h2>{task.task_key}</h2></div><button className="icon-button" aria-label="Close task details" onClick={onClose}><X size={19} /></button></header><div className="drawer-status"><StatusBadge status={task.status} /><code>{shortId(task.task_run_id)}</code></div><dl className="detail-list"><div><dt>Worker</dt><dd>{task.assigned_worker_id ? shortId(task.assigned_worker_id) : "Unassigned"}</dd></div><div><dt>Attempts</dt><dd>{task.attempt_count} / {task.max_attempts}</dd></div><div><dt>Runtime</dt><dd>{formatDuration(task.started_at, task.completed_at)}</dd></div><div><dt>Lease expires</dt><dd>{formatDate(task.lease_expires_at)}</dd></div><div><dt>Next retry</dt><dd>{formatDate(task.next_retry_at)}</dd></div><div><dt>Priority</dt><dd>{task.priority}</dd></div></dl>{task.error && <section className="error-box"><strong>Latest error</strong><p>{errorSummary(task.error)}</p><pre>{JSON.stringify(task.error, null, 2)}</pre></section>}<section className="attempt-section"><h3>Attempt history</h3>{loading && <LoadingState label="Loading attempts" />}{error && <ErrorState message={error} />}{attempts?.length === 0 && <EmptyState title="No attempts yet" description="This task has not been claimed by a worker." />}{attempts?.map((attempt) => <article className="attempt-card" key={attempt.id}><div><strong>Attempt {attempt.attempt_number}</strong><StatusBadge status={attempt.status} /></div><dl><div><dt>Worker</dt><dd>{attempt.worker_id ? shortId(attempt.worker_id) : "—"}</dd></div><div><dt>Duration</dt><dd>{formatDuration(attempt.started_at, attempt.completed_at)}</dd></div><div><dt>Retryable</dt><dd>{attempt.retryable === null ? "—" : attempt.retryable ? "Yes" : "No"}</dd></div></dl>{attempt.error && <p className="danger-copy">{errorSummary(attempt.error)}</p>}</article>)}</section></aside></div>;
}
