import { useCallback, useEffect, useState } from "react";

import { subscribeEvents } from "./api";

export function useResource<T>(
  load: () => Promise<T>,
  refreshMs = 0,
  workflowRunId?: string,
) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const refresh = useCallback(async () => {
    try {
      const next = await load();
      setData(next);
      setError(null);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "The request failed");
    } finally {
      setLoading(false);
    }
  }, [load]);

  useEffect(() => {
    let active = true;
    const run = async () => {
      try {
        const next = await load();
        if (active) {
          setData(next);
          setError(null);
        }
      } catch (reason) {
        if (active) setError(reason instanceof Error ? reason.message : "The request failed");
      } finally {
        if (active) setLoading(false);
      }
    };
    void run();
    const interval = refreshMs > 0 ? window.setInterval(() => void run(), refreshMs) : undefined;
    const unsubscribe =
      refreshMs > 0
        ? subscribeEvents({
            workflowRunId,
            onEvent: () => void run(),
            onReconnect: () => void run(),
          })
        : undefined;
    return () => {
      active = false;
      if (interval !== undefined) window.clearInterval(interval);
      unsubscribe?.();
    };
  }, [load, refreshMs, workflowRunId]);

  return { data, error, loading, refresh };
}
