# Ballast

Physical memory pressure for BB — what is holding your RAM on every machine BB
runs agents on, which thread took it, and how to shed load before a machine
starts paging.

![sidebar: Ballast 85%](assets/icon.svg)

## Install

```sh
bb plugin install git:https://github.com/cdias900/bb-plugin-ballast.git
```

This is a fork of
[braedonsaunders/bb-plugin-ballast](https://github.com/braedonsaunders/bb-plugin-ballast)
that adds multiple machines. Remove the upstream plugin first: both use the
plugin id `ballast`.

Ballast's icon in the navigation rail carries the RAM-used percentage of the
busiest machine
as a small badge (muted, then red, then a filled red pill as pressure climbs),
adds a **Ballast** panel, and registers `bb ballast` plus three agent tools.

## Why not just read `memory_pressure`

Because it lies. On the machine this was written for it reported 61% free while
the box held 5.2 GB of swap and 6 GB of compressed pages, with 1.4 GB actually
unused — it counts inactive pages as free.

Ballast reads `vm_stat` page classes and reports what Activity Monitor reports,
plus the rates that predict trouble:

| | |
|---|---|
| **Headroom** | free + clean file cache + purgeable — what the next allocation can draw on before anything has to be compressed or paged out |
| **Paging in** | bytes/second read back from swap. The only signal here that measures harm rather than risk |
| **Compression ratio** | how hard the compressor is working to keep the illusion up |
| **Kernel pressure** | macOS's own verdict, which outranks our arithmetic |

Each is graded separately and the worst wins. Swap that is merely *resident*
never raises the level — pages parked there since yesterday cost nothing.

## Every machine

Ballast ships a host entry that BB runs on each enrolled machine, so the
server, a laptop and any other machine BB reaches are all sampled where they
run. Each one gets its own guard loop, history, activity log and relief plan.
A machine that disconnects is shown as offline and its guard stops until it
returns.

The panel opens on the busiest machine and switches between them. Agent tools
read the machine their thread runs on unless they pass `host`, and relief ids
name the machine they were planned on, so an id can only ever signal processes
on that machine, re-checked against a process table read there.

## Memory by thread

Processes are matched to BB threads through worktree paths and argv, so the
panel can say

```
1.49 GB  Fleet8 w3 — e2e inventory to COGS     3 processes
 696 MB  Fleet8 p3 — expense settlement types  5 processes
```

instead of listing six identical `node` rows. That is what makes an
intervention possible: you can steer a thread, but you cannot steer a PID.

## The ladder

Four rungs in order of cost. **All of them are off until you turn them on.**
Ballast reports and plans on a fresh install; it stops nothing.

| Rung | Costs | Fires at |
|---|---|---|
| Throttle BB concurrency | nothing — reversible, auto-restored | warn |
| Ask threads to release memory | a turn | warn |
| Stop disposable processes | whatever it stops | critical |
| Hand the problem to an agent | a thread, once per 20 min | critical |

Escalation runs the spawned thread unattended with full permissions — an agent
that stalls on an approval prompt is useless when nobody is at the keyboard —
and it only starts when the plan has something actionable in it. Steering goes
only to threads that are running right now, never to the composer inbox.

## What it will not stop

Candidates are only ever headless browsers, dev servers, test runners and build
tools, and only when nothing can still be waiting on them — in practice,
orphaned. The one exception is a headless browser idle at no CPU past the
window. A process with a live parent is being held by it, so idle alone never
makes one safe: a language server or bundler at 0% CPU is waiting for work, not
finished.

Refused by construction: agents, BB itself, editors, your browser, containers,
system processes, other users' processes, anything under a minute old, anything
on a protected port, anything matching your exempt patterns, and anything
Ballast could not confidently classify. The plan shows refusals with their
reason rather than hiding them.

`relieve` never accepts a PID — only ids minted by `plan`, re-derived against a
freshly read process table at the moment of the signal, so a recycled PID is
refused rather than killed.

## Cost of running it

A healthy machine costs one memory read a minute, made by Ballast's host entry
on that machine and returned to the server over BB's host RPC: no process
table. The process table is read only when you are looking at the panel, an
agent asks, or a machine is under pressure with at least one rung switched on.
Those reads are cached and de-duplicate concurrent callers. The panel is
push-driven and idles completely when hidden.

## CLI

```sh
bb ballast hosts               # one line per machine
bb ballast status              # pressure and the signals behind it
bb ballast top --limit 20      # largest consumers, by tree and by thread
bb ballast plan                # candidates with ids
bb ballast relieve --safe      # dry run; add --yes to apply
bb ballast log                 # what the guard has done
bb ballast restore             # undo concurrency throttles

# every command but hosts and restore takes --host <name|id>; without it,
# it covers every connected machine
```

## Agent tools

`ballast_status`, `ballast_plan`, `ballast_relieve`, plus a skill. While a
machine is under pressure Ballast injects its numbers into every thread running
on it; below the watch threshold it contributes nothing.

## Settings

In the panel's **Settings** tab: thresholds, the idle window, protected ports
and process patterns, and a switch per rung. Nothing machine-specific ships as
a default — the protected-port list starts empty on purpose.

## Requirements

macOS or Linux. Swap, compression and kernel pressure level are read where the
platform exposes them and reported as absent where it does not.

## Licence

MIT.
