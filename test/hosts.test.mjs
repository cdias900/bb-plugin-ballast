import assert from "node:assert/strict";
import { test } from "node:test";
import {
  candidateHostId,
  hostCandidateId,
  pickHost,
  rankHosts,
  threadsOnHost,
} from "../lib/hosts.ts";

const mac = { id: "host_mac", name: "Pedro's MacBook Pro", connected: true };
const vm = { id: "host_vm", name: "ubuntu-dev", connected: true };
const vm2 = { id: "host_vm2", name: "ubuntu-ci", connected: false };

test("a candidate id carries the machine it was planned on", () => {
  const id = hostCandidateId("host_vm", "kill:4242:dev-server");
  assert.equal(candidateHostId(id), "host_vm");
});

test("an id without a machine routes nowhere", () => {
  assert.equal(candidateHostId("kill:4242:dev-server"), null);
  assert.equal(candidateHostId("/kill:4242:dev-server"), null);
});

test("the same pid planned on two machines yields two distinct ids", () => {
  const onMac = hostCandidateId(mac.id, "kill:4242:dev-server");
  const onVm = hostCandidateId(vm.id, "kill:4242:dev-server");
  assert.notEqual(onMac, onVm);
  assert.equal(candidateHostId(onMac), mac.id);
  assert.equal(candidateHostId(onVm), vm.id);
});

test("a machine is picked by id, by name, or by an unambiguous part of its name", () => {
  const hosts = [mac, vm, vm2];
  assert.equal(pickHost(hosts, "host_vm"), vm);
  assert.equal(pickHost(hosts, "UBUNTU-DEV"), vm);
  assert.equal(pickHost(hosts, "macbook"), mac);
});

test("an ambiguous or unknown selector picks nothing", () => {
  const hosts = [mac, vm, vm2];
  assert.equal(pickHost(hosts, "ubuntu"), null);
  assert.equal(pickHost(hosts, "windows"), null);
  assert.equal(pickHost(hosts, "  "), null);
});

test("the busiest readable machine ranks first, unreadable ones last", () => {
  const summary = (id, overrides) => ({
    id,
    name: id,
    connected: true,
    level: "ok",
    usedFraction: 0.5,
    headroomBytes: 1,
    error: null,
    ...overrides,
  });
  const ranked = rankHosts([
    summary("offline", { connected: false, level: null, usedFraction: null }),
    summary("calm", { usedFraction: 0.9 }),
    summary("broken", { error: "timeout", level: null }),
    summary("warn", { level: "warn", usedFraction: 0.6 }),
    summary("busier-calm", { usedFraction: 0.95 }),
  ]);
  const ids = ranked.map((row) => row.id);
  assert.deepEqual(ids.slice(0, 3), ["warn", "busier-calm", "calm"]);
  assert.deepEqual(new Set(ids.slice(3)), new Set(["offline", "broken"]));
});

test("thread paths from another machine never attribute processes here", () => {
  const threads = [
    { threadId: "thr_mac", hostId: "host_mac", path: "/Users/pedro/dev/app" },
    { threadId: "thr_vm", hostId: "host_vm", path: "/Users/pedro/dev/app" },
  ];
  assert.deepEqual(
    threadsOnHost(threads, "host_vm").map((row) => row.threadId),
    ["thr_vm"],
  );
});
