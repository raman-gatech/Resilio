import { Background, Controls, MarkerType, Position, ReactFlow, type Edge, type Node } from "@xyflow/react";
import "@xyflow/react/dist/style.css";

import type { TaskDefinition, TaskRun, TaskStatus } from "../types";
import { StatusBadge } from "./StatusBadge";

function taskLevels(tasks: TaskDefinition[]): Map<string, number> {
  const byId = new Map(tasks.map((task) => [task.id, task]));
  const levels = new Map<string, number>();
  const visit = (id: string, path = new Set<string>()): number => {
    if (levels.has(id)) return levels.get(id) ?? 0;
    if (path.has(id)) return 0;
    path.add(id);
    const task = byId.get(id);
    const level = task?.depends_on.length
      ? Math.max(...task.depends_on.map((dependency) => visit(dependency, path))) + 1
      : 0;
    path.delete(id);
    levels.set(id, level);
    return level;
  };
  tasks.forEach((task) => visit(task.id));
  return levels;
}

export function WorkflowGraph({ definitions, runs = [], onTaskSelect }: { definitions: TaskDefinition[]; runs?: TaskRun[]; onTaskSelect?: (task: TaskRun) => void }) {
  const levels = taskLevels(definitions);
  const runByKey = new Map(runs.map((run) => [run.task_key, run]));
  const grouped = new Map<number, string[]>();
  definitions.forEach((task) => {
    const level = levels.get(task.id) ?? 0;
    grouped.set(level, [...(grouped.get(level) ?? []), task.id]);
  });
  const nodes: Node[] = definitions.map((task) => {
    const level = levels.get(task.id) ?? 0;
    const peers = grouped.get(level) ?? [];
    const index = peers.indexOf(task.id);
    const run = runByKey.get(task.id);
    const status: TaskStatus = run?.status ?? (task.depends_on.length ? "BLOCKED" : "READY");
    return {
      id: task.id,
      position: { x: index * 270 - ((peers.length - 1) * 270) / 2, y: level * 150 },
      data: {
        label: <div className="graph-node-label"><strong>{task.id}</strong><span>{task.handler}</span><StatusBadge status={status} /></div>,
      },
      className: `graph-node graph-${status.toLowerCase()}`,
      sourcePosition: Position.Bottom,
      targetPosition: Position.Top,
    };
  });
  const edges: Edge[] = definitions.flatMap((task) =>
    task.depends_on.map((dependency) => ({
      id: `${dependency}-${task.id}`,
      source: dependency,
      target: task.id,
      markerEnd: { type: MarkerType.ArrowClosed, color: "#506071" },
      style: { stroke: "#506071", strokeWidth: 1.5 },
    })),
  );
  return (
    <div className="workflow-graph" role="region" aria-label="Workflow dependency graph">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        fitView
        fitViewOptions={{ padding: 0.28 }}
        minZoom={0.35}
        maxZoom={1.5}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={Boolean(onTaskSelect)}
        onNodeClick={(_, node) => {
          const run = runByKey.get(node.id);
          if (run) onTaskSelect?.(run);
        }}
      >
        <Background color="#26313d" gap={24} size={1} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
