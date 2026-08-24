import { lazy, Suspense } from "react";
import { Navigate, Route, Routes } from "react-router-dom";

import "./App.css";
import { Layout } from "./components/Layout";
import { LoadingState } from "./components/States";

const DashboardPage = lazy(() => import("./pages/DashboardPage").then((module) => ({ default: module.DashboardPage })));
const WorkflowsPage = lazy(() => import("./pages/WorkflowsPage").then((module) => ({ default: module.WorkflowsPage })));
const WorkflowDetailPage = lazy(() => import("./pages/WorkflowDetailPage").then((module) => ({ default: module.WorkflowDetailPage })));
const WorkersPage = lazy(() => import("./pages/WorkersPage").then((module) => ({ default: module.WorkersPage })));
const WorkerDetailPage = lazy(() => import("./pages/WorkersPage").then((module) => ({ default: module.WorkerDetailPage })));
const DeadLetterPage = lazy(() => import("./pages/DeadLetterPage").then((module) => ({ default: module.DeadLetterPage })));
const CreateWorkflowPage = lazy(() => import("./pages/CreateWorkflowPage").then((module) => ({ default: module.CreateWorkflowPage })));

export function App() {
  return (
    <Suspense fallback={<LoadingState />}>
      <Routes>
        <Route element={<Layout />}>
          <Route index element={<DashboardPage />} />
          <Route path="workflows" element={<WorkflowsPage />} />
          <Route path="workflows/:runId" element={<WorkflowDetailPage />} />
          <Route path="workers" element={<WorkersPage />} />
          <Route path="workers/:workerId" element={<WorkerDetailPage />} />
          <Route path="dead-letter" element={<DeadLetterPage />} />
          <Route path="create" element={<CreateWorkflowPage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Route>
      </Routes>
    </Suspense>
  );
}
