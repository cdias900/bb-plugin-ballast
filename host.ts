import { hostname, platform } from "node:os";
import { experimental_defineHostEntry } from "@get-bb/plugin-sdk/host";
import type { ProcessRow } from "./lib/contract";
import { hostContract } from "./lib/host-contract";
import { sampleMemory } from "./lib/memory";
import { groupConsumers, readProcesses } from "./lib/procs";
import { applyRelief } from "./lib/relieve";

function ancestorPids(rows: readonly ProcessRow[]): Set<number> {
  const byPid = new Map(rows.map((row) => [row.pid, row] as const));
  const pids = new Set<number>([process.pid]);
  let current = byPid.get(process.pid);
  while (current !== undefined && current.ppid > 1 && !pids.has(current.ppid)) {
    pids.add(current.ppid);
    current = byPid.get(current.ppid);
  }
  return pids;
}

export default experimental_defineHostEntry({
  contract: hostContract,
  handlers: {
    sample: ({ cursor }) => sampleMemory(cursor),
    async processes() {
      const rows = await readProcesses();
      return {
        rows,
        selfPids: [...ancestorPids(rows)],
        platform: platform(),
        hostname: hostname(),
      };
    },
    async terminate({ candidates, config, dryRun }) {
      const rows = await readProcesses();
      return applyRelief({
        candidates: candidates.filter((candidate) => candidate.action === "terminate"),
        rows,
        consumers: groupConsumers(rows, new Map(), { minBytes: 0 }),
        config: {
          protectedPorts: new Set(config.protectedPorts),
          exemptPatterns: config.exemptPatterns,
          idleSeconds: config.idleSeconds,
          protectedThreadIds: new Set(config.protectedThreadIds),
        },
        selfPids: ancestorPids(rows),
        dryRun,
        log: () => {},
        steer: () => Promise.reject(new Error("steering runs on the server")),
      });
    },
  },
});
