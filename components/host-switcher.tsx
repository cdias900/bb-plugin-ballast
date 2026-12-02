import { useCallback, useEffect, useState, useSyncExternalStore } from "react";
import { useRealtime, useRpc } from "@get-bb/plugin-sdk/app";
import { cn } from "@/lib/utils";
import { formatBytes, formatPercent } from "@/lib/format";
import { levelTone, toneFill, toneText } from "@/lib/ui";
import type { HostSummary } from "@/lib/contract";
import type { rpcContract } from "@/server";

const HOSTS_POLL_MS = 30_000;

let selectedHostId: string | null = null;
const listeners = new Set<() => void>();

export function selectHost(hostId: string | null): void {
  if (hostId === selectedHostId) return;
  selectedHostId = hostId;
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function useSelectedHost(): string | null {
  return useSyncExternalStore(subscribe, () => selectedHostId, () => selectedHostId);
}

export function useHosts(): HostSummary[] | null {
  const rpc = useRpc<typeof rpcContract>();
  const [hosts, setHosts] = useState<HostSummary[] | null>(null);

  const load = useCallback(() => {
    rpc.call("hosts").then((result) => setHosts(result.hosts), () => {});
  }, [rpc]);

  useEffect(() => {
    load();
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") load();
    }, HOSTS_POLL_MS);
    return () => window.clearInterval(timer);
  }, [load]);
  useRealtime("pressure", load);

  return hosts;
}

function HostReading({ host }: { host: HostSummary }) {
  if (!host.connected) return <span className="text-muted-foreground">offline</span>;
  if (host.error !== null || host.level === null) {
    return <span className="text-muted-foreground">unreadable</span>;
  }
  return (
    <span className={cn("tabular-nums", toneText[levelTone(host.level)])}>
      {formatPercent(host.usedFraction ?? 0, 0)}
    </span>
  );
}

export function HostSwitcher({ activeHostId }: { activeHostId: string }) {
  const hosts = useHosts();
  if (hosts === null || hosts.length < 2) return null;
  return (
    <nav
      aria-label="Machines"
      className="flex shrink-0 gap-1 overflow-x-auto border-b border-border px-3 py-1.5"
    >
      {hosts.map((host) => (
        <button
          key={host.id}
          type="button"
          disabled={!host.connected || host.error !== null}
          onClick={() => selectHost(host.id)}
          className={cn(
            "inline-flex shrink-0 items-center gap-2 rounded-md px-2.5 py-1 text-xs font-medium disabled:opacity-50",
            host.id === activeHostId
              ? "bg-muted text-foreground"
              : "text-muted-foreground hover:text-foreground",
          )}
        >
          <span className="max-w-48 truncate">{host.name}</span>
          <HostReading host={host} />
        </button>
      ))}
    </nav>
  );
}

export function HostList() {
  const hosts = useHosts();
  if (hosts === null) return null;
  return (
    <ul className="space-y-2">
      {hosts.map((host) => {
        const tone = levelTone(host.level ?? "ok");
        const used = host.usedFraction ?? 0;
        return (
          <li key={host.id}>
            <div className="flex items-baseline justify-between gap-3 text-sm">
              <span className="min-w-0 truncate">{host.name}</span>
              <span className="shrink-0 text-xs text-muted-foreground">
                <HostReading host={host} />
                {host.headroomBytes === null ? "" : ` · ${formatBytes(host.headroomBytes)} headroom`}
              </span>
            </div>
            <div className="mt-1 h-1.5 w-full overflow-hidden rounded-full bg-muted">
              <div
                className={cn("h-full rounded-full", toneFill[tone])}
                style={{ width: `${Math.min(100, used * 100)}%` }}
              />
            </div>
          </li>
        );
      })}
    </ul>
  );
}
