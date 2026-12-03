import { useEffect, useState } from "react";
import type { Status } from "../status";

export function useStatus() {
  const [receipt, setReceipt] = useState<{ status: Status; at: number }>();
  const [connection, setConnection] = useState<
    "starting" | "online" | "offline"
  >("starting");
  const [clock, setClock] = useState(() => performance.now());

  useEffect(() => {
    const controller = new AbortController();
    let timer: number;

    async function refresh() {
      try {
        const signal = AbortSignal.any([
          controller.signal,
          AbortSignal.timeout(4_000),
        ]);
        const response = await fetch("/api/status", {
          signal,
          cache: "no-store",
        });
        if (response.status === 503) {
          setConnection("starting");
          return;
        }
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const status: Status = await response.json();
        setReceipt({ status, at: performance.now() });
        setConnection("online");
      } catch {
        if (!controller.signal.aborted) setConnection("offline");
      } finally {
        if (!controller.signal.aborted)
          timer = window.setTimeout(refresh, 2_000);
      }
    }

    void refresh();
    const tick = window.setInterval(() => setClock(performance.now()), 1_000);
    return () => {
      controller.abort();
      window.clearTimeout(timer);
      window.clearInterval(tick);
    };
  }, []);

  const status = receipt?.status;
  const sampleAge = receipt
    ? receipt.status.sample_age_ms + Math.max(0, clock - receipt.at)
    : 0;
  return { status, connection, sampleAge };
}
