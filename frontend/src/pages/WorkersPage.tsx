import { ChevronLeft, Cpu, Server, TimerReset } from "lucide-react";
import { useCallback } from "react";
import { Link, useParams } from "react-router-dom";

import { api } from "../api";
import { PageHeader } from "../components/PageHeader";
import { EmptyState, ErrorState, LoadingState } from "../components/States";
import { StatusBadge } from "../components/StatusBadge";
import { formatDate, relativeTime, shortId } from "../format";
import { useResource } from "../useResource";

export function WorkersPage() {
  const load = useCallback(() => api.workers(), []);
  const { data, error, loading, refresh } = useResource(load, 3000);
  return <><PageHeader eyebrow="Execution fleet" title="Workers" description="Capacity, liveness, and execution counters from every registered worker." />{loading && !data ? <LoadingState label="Loading worker fleet" /> : error && !data ? <ErrorState message={error} retry={() => void refresh()} /> : !data?.length ? <EmptyState title="No registered workers" description="Start a worker process to register it with the control plane." /> : <section className="worker-card-grid">{data.map((worker) => { const utilization = worker.capacity ? (worker.active_tasks / worker.capacity) * 100 : 0; return <Link className="worker-card" to={`/workers/${worker.id}`} key={worker.id}><div className="worker-card-head"><span className={`worker-avatar worker-${worker.status.toLowerCase()}`}><Server size={20} /></span><div><h2>{worker.hostname}</h2><code>{shortId(worker.id)}</code></div><StatusBadge status={worker.status} /></div><div className="worker-util"><span><strong>{worker.active_tasks}</strong> / {worker.capacity} active</span><span>{utilization.toFixed(0)}%</span></div><div className="capacity-track"><span style={{ width: `${utilization}%` }} /></div><dl className="worker-stats"><div><dt>Completed</dt><dd>{worker.completed_tasks.toLocaleString()}</dd></div><div><dt>Failed</dt><dd>{worker.failed_tasks.toLocaleString()}</dd></div><div><dt>Heartbeat</dt><dd>{relativeTime(worker.last_heartbeat_at)}</dd></div></dl></Link>; })}</section>}</>;
}

export function WorkerDetailPage() {
  const { workerId = "" } = useParams();
  const load = useCallback(() => api.worker(workerId), [workerId]);
  const { data, error, loading, refresh } = useResource(load, 2000);
  if (loading && !data) return <LoadingState label="Loading worker details" />;
  if (error && !data) return <ErrorState message={error} retry={() => void refresh()} />;
  if (!data) return null;
  const utilization = data.capacity ? (data.active_tasks / data.capacity) * 100 : 0;
  return <><Link className="back-link" to="/workers"><ChevronLeft size={15} />Worker fleet</Link><PageHeader eyebrow={`Worker ${shortId(data.id)}`} title={data.hostname} description={`Registered ${formatDate(data.registered_at)}`} actions={<StatusBadge status={data.status} />} /><section className="metric-grid worker-detail-metrics"><Metric label="Active capacity" value={`${data.active_tasks} / ${data.capacity}`} icon={<Cpu />} /><Metric label="Completed" value={data.completed_tasks.toLocaleString()} icon={<Server />} /><Metric label="Failed" value={data.failed_tasks.toLocaleString()} icon={<TimerReset />} /><Metric label="Last heartbeat" value={relativeTime(data.last_heartbeat_at)} icon={<TimerReset />} /></section><section className="panel"><div className="panel-heading"><div><p className="eyebrow">Capacity utilization</p><h2>{utilization.toFixed(0)}% occupied</h2></div></div><div className="capacity-track large"><span style={{ width: `${utilization}%` }} /></div></section><section className="panel table-panel"><div className="panel-heading"><div><p className="eyebrow">Assigned execution</p><h2>Current tasks</h2></div><span>{data.current_tasks.length} tasks</span></div>{data.current_tasks.length === 0 ? <EmptyState title="No active tasks" description="This worker is currently idle." /> : <div className="table-scroll"><table><thead><tr><th>Task</th><th>Status</th><th>Attempt</th><th>Lease expiry</th><th>Workflow</th></tr></thead><tbody>{data.current_tasks.map((task) => <tr key={task.task_run_id}><td><strong>{task.task_key}</strong><br /><code>{shortId(task.task_run_id)}</code></td><td><StatusBadge status={task.status} /></td><td>{task.attempt_count}</td><td>{formatDate(task.lease_expires_at)}</td><td><Link to={`/workflows/${task.workflow_run_id}`}>{shortId(task.workflow_run_id)}</Link></td></tr>)}</tbody></table></div>}</section><section className="panel metadata-panel"><div className="panel-heading"><div><p className="eyebrow">Registration context</p><h2>Metadata</h2></div></div><pre>{JSON.stringify(data.metadata, null, 2)}</pre></section></>;
}

function Metric({ label, value, icon }: { label: string; value: string; icon: React.ReactNode }) { return <article className="metric-card tone-blue"><span className="metric-icon">{icon}</span><div><span>{label}</span><strong className="metric-text-value">{value}</strong></div></article>; }
