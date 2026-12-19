import { useEffect, useRef, useState, useCallback } from 'react';
import type { StreamEvent } from './api';
import { api } from './api';

export function usePoll<T>(fn: () => Promise<T>, ms: number, deps: unknown[] = []) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const fnRef = useRef(fn);
  fnRef.current = fn;
  const refresh = useCallback(async () => {
    try {
      setData(await fnRef.current());
      setError(null);
    } catch (e) {
      setError((e as Error).message);
    }
  }, []);
  useEffect(() => {
    let alive = true;
    const tick = async () => { if (alive) await refresh(); };
    tick();
    const id = setInterval(tick, ms);
    return () => { alive = false; clearInterval(id); };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ms, refresh, ...deps]);
  return { data, error, refresh };
}

export function useEventStream(onEvent?: (e: StreamEvent) => void) {
  const [events, setEvents] = useState<StreamEvent[]>([]);
  const [connected, setConnected] = useState(false);
  const cb = useRef(onEvent);
  cb.current = onEvent;
  useEffect(() => {
    let es: EventSource | null = null;
    let closed = false;
    api.recentEvents().then((r) => !closed && setEvents((prev) => (prev.length ? prev : r.slice().reverse()))).catch(() => {});
    const open = () => {
      es = new EventSource('/api/events/stream');
      es.onopen = () => setConnected(true);
      es.onerror = () => setConnected(false);
      es.onmessage = (m) => {
        try {
          const ev = JSON.parse(m.data) as StreamEvent;
          setEvents((prev) => [ev, ...prev].slice(0, 300));
          cb.current?.(ev);
        } catch { /* ignore */ }
      };
    };
    open();
    return () => { closed = true; es?.close(); };
  }, []);
  return { events, connected };
}
