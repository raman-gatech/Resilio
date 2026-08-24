import { Eye, RotateCcw, X } from "lucide-react";
import { useCallback, useState } from "react";
import { Link } from "react-router-dom";

import { api } from "../api";
import { PageHeader } from "../components/PageHeader";
import { EmptyState, ErrorState, LoadingState } from "../components/States";
import { StatusBadge } from "../components/StatusBadge";
import { errorSummary, formatDate, formatDuration, shortId } from "../format";
import type { DeadLetterTask, TaskAttempt } from "../types";
import { useResource } from "../useResource";

export function DeadLetterPage() {
  const load = useCallback(() => api.deadLetters(), []);
  const { data, error, loading, refresh } = useResource(load, 5000);
  const [selected, setSelected] = useState<DeadLetterTask | null>(null);
  const [retrying, setRetrying] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const retry = async (task: DeadLetterTask) => {
    setRetrying(task.task_run_id); setNotice(null);
    try { const run = await api.retryDeadLetter(task.task_run_id); setNotice(`Replay created: ${shortId(run.workflow_run_id)}`); await refresh(); } catch (reason) { setNotice(reason instanceof Error ? reason.message : "Retry failed"); } finally { setRetrying(null); }
  };
  return <><PageHeader eyebrow="Operator intervention" title="Dead-letter queue" description="Inspect exhausted tasks and replay their immutable source workflow as a new run." />{notice && <div className="inline-warning" role="status">{notice}</div>}{loading && !data ? <LoadingState label="Loading dead-letter tasks" /> : error && !data ? <ErrorState message={error} retry={() => void refresh()} /> : !data?.length ? <EmptyState title="Dead-letter queue is clear" description="No task has exhausted its retry policy." /> : <section className="panel table-panel"><div className="table-scroll"><table><thead><tr><th>Task</th><th>Workflow</th><th>Attempts</th><th>Latest error</th><th>Failed at</th><th><span className="sr-only">Actions</span></th></tr></thead><tbody>{data.map((task) => <tr key={task.task_run_id}><td><strong>{task.task_key}</strong><br /><code>{shortId(task.task_run_id)}</code></td><td><Link to={`/workflows/${task.workflow_run_id}`}>{shortId(task.workflow_run_id)}</Link></td><td>{task.attempt_count} / {task.max_attempts}</td><td className="error-cell">{errorSummary(task.error)}</td><td>{formatDate(task.completed_at)}</td><td><div className="row-actions"><button className="button secondary compact" onClick={() => setSelected(task)}><Eye size={14} />Inspect</button><button className="button primary compact" disabled={retrying === task.task_run_id} onClick={() => void retry(task)}><RotateCcw size={14} />{retrying === task.task_run_id ? "Retrying…" : "Retry"}</button></div></td></tr>)}</tbody></table></div></section>}{selected && <DeadLetterDrawer task={selected} onClose={() => setSelected(null)} />}</>;
}

function DeadLetterDrawer({ task, onClose }: { task: DeadLetterTask; onClose: () => void }) {
  const load = useCallback(() => api.attempts(task.task_run_id), [task.task_run_id]);
  const { data, error, loading } = useResource<TaskAttempt[]>(load);
  return <div className="drawer-layer"><button className="drawer-scrim" aria-label="Close dead-letter details" onClick={onClose} /><aside className="task-drawer"><header><div><p className="eyebrow">Dead-letter task</p><h2>{task.task_key}</h2></div><button className="icon-button" aria-label="Close dead-letter details" onClick={onClose}><X size={19} /></button></header><div className="drawer-status"><StatusBadge status="DEAD_LETTER" /><code>{shortId(task.task_run_id)}</code></div><section className="error-box"><strong>Terminal error</strong><p>{errorSummary(task.error)}</p><pre>{JSON.stringify(task.error, null, 2)}</pre></section><section className="attempt-section"><h3>Every attempt</h3>{loading && <LoadingState />}{error && <ErrorState message={error} />}{data?.map((attempt) => <article className="attempt-card" key={attempt.id}><div><strong>Attempt {attempt.attempt_number}</strong><StatusBadge status={attempt.status} /></div><p>{formatDuration(attempt.started_at, attempt.completed_at)} · worker {attempt.worker_id ? shortId(attempt.worker_id) : "unassigned"}</p>{attempt.error && <pre>{JSON.stringify(attempt.error, null, 2)}</pre>}</article>)}</section></aside></div>;
}
