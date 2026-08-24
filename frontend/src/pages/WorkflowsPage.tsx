import { Plus, Search } from "lucide-react";
import { useCallback, useMemo, useState } from "react";
import { Link } from "react-router-dom";

import { api } from "../api";
import { PageHeader } from "../components/PageHeader";
import { EmptyState, ErrorState, LoadingState } from "../components/States";
import { StatusBadge } from "../components/StatusBadge";
import { formatDate, formatDuration, shortId } from "../format";
import { useResource } from "../useResource";

const filters = ["ALL", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"] as const;

export function WorkflowsPage() {
  const load = useCallback(() => api.runs(), []);
  const { data, error, loading, refresh } = useResource(load, 5000);
  const [filter, setFilter] = useState<(typeof filters)[number]>("ALL");
  const [query, setQuery] = useState("");
  const visible = useMemo(() => (data ?? []).filter((run) => {
    const matchesStatus = filter === "ALL" || run.status === filter;
    const needle = query.toLowerCase();
    return matchesStatus && (!needle || run.definition_name.toLowerCase().includes(needle) || run.workflow_run_id.includes(needle) || run.tenant_id.includes(needle));
  }), [data, filter, query]);

  return (
    <>
      <PageHeader eyebrow="Execution history" title="Workflows" description="Inspect durable runs across every tenant and definition version." actions={<Link className="button primary" to="/create"><Plus size={16} />New workflow</Link>} />
      <div className="toolbar">
        <label className="search-field"><Search size={16} aria-hidden="true" /><span className="sr-only">Search workflows</span><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Search name, run, or tenant" /></label>
        <div className="filter-group" aria-label="Filter workflows by status">{filters.map((item) => <button key={item} className={filter === item ? "active" : ""} onClick={() => setFilter(item)}>{item}</button>)}</div>
      </div>
      {loading && !data ? <LoadingState label="Loading workflow runs" /> : error && !data ? <ErrorState message={error} retry={() => void refresh()} /> : visible.length === 0 ? <EmptyState title="No matching workflows" description="Start a workflow or adjust the current filters." /> : (
        <section className="panel table-panel">
          <div className="table-scroll"><table>
            <thead><tr><th>Definition / run</th><th>Status</th><th>Task progress</th><th>Attempts in flight</th><th>Duration</th><th>Created</th></tr></thead>
            <tbody>{visible.map((run) => <tr key={run.workflow_run_id}>
              <td><Link className="primary-cell" to={`/workflows/${run.workflow_run_id}`}><strong>{run.definition_name} <small>v{run.definition_version}</small></strong><span>{shortId(run.workflow_run_id)} · tenant {shortId(run.tenant_id)}</span></Link></td>
              <td><StatusBadge status={run.status} /></td>
              <td><span>{run.completed_task_count} / {run.task_count} complete</span><div className="mini-progress"><span style={{ width: `${run.task_count ? (run.completed_task_count / run.task_count) * 100 : 0}%` }} /></div></td>
              <td>{run.active_task_count} active{run.failed_task_count > 0 && <span className="danger-copy"> · {run.failed_task_count} failed</span>}</td>
              <td>{formatDuration(run.started_at, run.finished_at)}</td>
              <td>{formatDate(run.created_at)}</td>
            </tr>)}</tbody>
          </table></div>
        </section>
      )}
    </>
  );
}
