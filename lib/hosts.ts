import type { HostSummary, PressureLevel } from "./contract";

export interface HostRef {
  id: string;
  name: string;
  connected: boolean;
}

const HOST_SEPARATOR = "/";

export function hostCandidateId(hostId: string, candidateId: string): string {
  return `${hostId}${HOST_SEPARATOR}${candidateId}`;
}

export function candidateHostId(id: string): string | null {
  const index = id.indexOf(HOST_SEPARATOR);
  return index > 0 ? id.slice(0, index) : null;
}

export function pickHost<T extends HostRef>(hosts: readonly T[], selector: string): T | null {
  const wanted = selector.trim().toLowerCase();
  if (wanted === "") return null;
  const exact = hosts.find(
    (host) => host.id.toLowerCase() === wanted || host.name.toLowerCase() === wanted,
  );
  if (exact !== undefined) return exact;
  const partial = hosts.filter((host) => host.name.toLowerCase().includes(wanted));
  return partial.length === 1 ? (partial[0] ?? null) : null;
}

const LEVEL_RANK: Record<PressureLevel, number> = { ok: 0, watch: 1, warn: 2, critical: 3 };

export function rankHosts(summaries: readonly HostSummary[]): HostSummary[] {
  const readable = (row: HostSummary) => row.connected && row.error === null && row.level !== null;
  return [...summaries].sort((a, b) => {
    if (readable(a) !== readable(b)) return readable(a) ? -1 : 1;
    const level = LEVEL_RANK[b.level ?? "ok"] - LEVEL_RANK[a.level ?? "ok"];
    if (level !== 0) return level;
    return (b.usedFraction ?? 0) - (a.usedFraction ?? 0);
  });
}

export function threadsOnHost<T extends { hostId: string }>(threads: readonly T[], hostId: string): T[] {
  return threads.filter((thread) => thread.hostId === hostId);
}
