import { AlertTriangle, Inbox, LoaderCircle, RotateCw } from "lucide-react";

export function LoadingState({ label = "Loading operational state" }: { label?: string }) {
  return <div className="state-panel" role="status"><LoaderCircle className="spin" /><span>{label}</span></div>;
}

export function ErrorState({ message, retry }: { message: string; retry?: () => void }) {
  return (
    <div className="state-panel error-panel" role="alert">
      <AlertTriangle />
      <div><strong>Could not load this view</strong><span>{message}</span></div>
      {retry && <button className="button secondary" onClick={retry}><RotateCw size={15} />Retry</button>}
    </div>
  );
}

export function EmptyState({ title, description }: { title: string; description: string }) {
  return <div className="empty-state"><Inbox /><strong>{title}</strong><span>{description}</span></div>;
}
