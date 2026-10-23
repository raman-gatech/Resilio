import { Activity, ArrowRight, Boxes, Clock3, RotateCcw, Server, TriangleAlert, Zap } from "lucide-react";
import { useCallback, useState } from "react";
import { Link } from "react-router-dom";
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { api } from "../api";
import { formatDate, formatLatency, shortId } from "../format";
import { PageHeader } from "../components/PageHeader";
import { ErrorState, LoadingState } from "../components/States";
import { StatusBadge } from "../components/StatusBadge";
import { useResource } from "../useResource";

export function DashboardPage() {
  const [bursting, setBursting] = useState(false);
  const load = useCallback(async () => {
    const [summary, runs, workers] = await Promise.all([api.summary(), api.runs(), api.workers()]);
    return { summary, runs: runs.slice(0, 6), workers };
  }, []);
  const { data, error, loading, refresh } = useResource(load, 5000);

  const handleDemoBurst = useCallback(async () => {
    if (bursting) return;
    setBursting(true);
    try {
      await api.triggerDemoBurst(2);
      await refresh();
    } finally {
      setBursting(false);
    }
  }, [bursting, refresh]);

  if (loading && !data) return <LoadingState />;
  if (error && !data) return <ErrorState message={error} retry={() => void refresh()} />;
  if (!data) return null;
  const { summary, runs, workers } = data;
  const workerCapacity = workers.reduce((total, worker) => total + worker.capacity, 0);
  const activeCapacity = workers.reduce((total, worker) => total + worker.active_tasks, 0);

  return (
    <>
      <PageHeader
        eyebrow="Control plane"
        title="Operations overview"
        description="A live view of durable workflow state, execution pressure, and worker capacity."
        actions={
          <div style={{ display: "flex", gap: "0.75rem", flexWrap: "wrap" }}>
            <button
              type="button"
              className="button"
              disabled={bursting}
              onClick={() => void handleDemoBurst()}
            >
              <Zap size={16} />
              {bursting ? "Launching burst..." : "Launch demo burst"}
            </button>
            <Link className="button primary" to="/create">Create workflow <ArrowRight size={16} /></Link>
          </div>
        }
      />
      {error && <div className="inline-warning" role="status">Showing the last successful snapshot: {error}</div>}
      <section className="metric-grid" aria-label="System metrics">
        <Metric icon={<Boxes />} label="Running workflows" value={summary.running_workflows} tone="blue" />
        <Metric icon={<Activity />} label="Queued tasks" value={summary.queued_tasks} tone="amber" />
        <Metric icon={<Server />} label="Active workers" value={summary.active_workers} tone="green" />
        <Metric icon={<TriangleAlert />} label="Failed tasks" value={summary.failed_tasks} tone="red" />
      </section>
      <section className="split-grid dashboard-grid">
        <article className="panel chart-panel">
          <div className="panel-heading">
            <div><p className="eyebrow">Last 60 minutes</p><h2>Task activity</h2></div>
            <span className="measured-label">PostgreSQL measured</span>
          </div>
          <div className="chart-wrap" role="img" aria-label="Queued and completed task activity chart">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={summary.activity} margin={{ top: 10, right: 8, left: -28, bottom: 0 }}>
                <CartesianGrid stroke="#25313c" vertical={false} />
                <XAxis dataKey="timestamp" tickFormatter={(value: string) => new Date(value).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })} stroke="#708090" fontSize={11} />
                <YAxis allowDecimals={false} stroke="#708090" fontSize={11} />
                <Tooltip contentStyle={{ background: "#131b23", border: "1px solid #334252", borderRadius: 8 }} labelFormatter={(value) => formatDate(String(value))} />
                <Area type="monotone" dataKey="queued" stroke="#d5a84b" fill="#d5a84b" fillOpacity={0.12} strokeWidth={2} />
                <Area type="monotone" dataKey="completed" stroke="#58c58b" fill="#58c58b" fillOpacity={0.1} strokeWidth={2} />
              </AreaChart>
            </ResponsiveContainer>
          </div>
          <div className="inline-metrics">
            <div><span>Throughput</span><strong>{summary.tasks_per_second.toFixed(2)} tasks/s</strong></div>
            <div><span>p95 scheduling</span><strong>{formatLatency(summary.scheduling_latency_p95_ms)}</strong></div>
            <div><span>Retries</span><strong>{summary.retry_count}</strong></div>
          </div>
        </article>
        <article className="panel capacity-panel">
          <div className="panel-heading"><div><p className="eyebrow">Execution fleet</p><h2>Worker capacity</h2></div><Link to="/workers">View fleet</Link></div>
          <div className="capacity-number"><strong>{activeCapacity}</strong><span>of {workerCapacity} slots occupied</span></div>
          <div className="capacity-track" role="progressbar" aria-label="Worker slots occupied" aria-valuemin={0} aria-valuemax={workerCapacity} aria-valuenow={activeCapacity}><span style={{ width: `${workerCapacity ? Math.min(100, (activeCapacity / workerCapacity) * 100) : 0}%` }} /></div>
          <div className="worker-mini-list">
            {workers.slice(0, 5).map((worker) => (
              <Link to={`/workers/${worker.id}`} key={worker.id}>
                <span className={`worker-dot worker-${worker.status.toLowerCase()}`} />
                <span><strong>{worker.hostname}</strong><small>{worker.active_tasks} / {worker.capacity} active</small></span>
                <StatusBadge status={worker.status} />
              </Link>
            ))}
            {workers.length === 0 && <p className="muted">No workers have registered.</p>}
          </div>
        </article>
      </section>
      <section className="panel table-panel">
        <div className="panel-heading"><div><p className="eyebrow">Latest execution</p><h2>Recent workflows</h2></div><Link to="/workflows">All workflows</Link></div>
        <div className="table-scroll">
          <table>
            <thead><tr><th>Workflow</th><th>Status</th><th>Progress</th><th>Tenant</th><th>Started</th></tr></thead>
            <tbody>{runs.map((run) => (
              <tr key={run.workflow_run_id}>
                <td><Link className="primary-cell" to={`/workflows/${run.workflow_run_id}`}><strong>{run.definition_name}</strong><span>{shortId(run.workflow_run_id)}</span></Link></td>
                <td><StatusBadge status={run.status} /></td>
                <td><div className="progress-label"><span>{run.completed_task_count} / {run.task_count}</span></div><div className="mini-progress"><span style={{ width: `${run.task_count ? (run.completed_task_count / run.task_count) * 100 : 0}%` }} /></div></td>
                <td><code>{shortId(run.tenant_id)}</code></td>
                <td>{formatDate(run.started_at ?? run.created_at)}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
      </section>
      <footer className="snapshot-time"><Clock3 size={14} /> Refreshed {formatDate(summary.generated_at)} <button onClick={() => void refresh()}><RotateCcw size={13} />Refresh</button></footer>
    </>
  );
}

function Metric({ icon, label, value, tone }: { icon: React.ReactNode; label: string; value: number; tone: string }) {
  return <article className={`metric-card tone-${tone}`}><span className="metric-icon">{icon}</span><div><span>{label}</span><strong>{value.toLocaleString()}</strong></div></article>;
}
