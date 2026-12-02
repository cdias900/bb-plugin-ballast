# Ballast (fork)

Fork of braedonsaunders/bb-plugin-ballast with multi-machine support. The server
entry (`server.ts`) plans and decides; the host entry (`host.ts`) samples memory,
reads the process table and signals processes on each enrolled machine.

- Typecheck: `npx tsc --noEmit -p tsconfig.json`
- Test: `npm test`
- Build: `bb plugin build` (`dist/` is not committed; bb builds git installs)
- Deploy: push to `main`, then `bb plugin update ballast --yes`. The installed
  source is `git:https://github.com/cdias900/bb-plugin-ballast.git`.
- Relief must stay host-scoped: candidate ids carry their host id, and
  re-authorization plus signalling happen in `host.ts` against a table read on
  that machine. `test/hosts.test.mjs` covers the routing rules.
- Keep `README.md`, `skills/ballast/SKILL.md` and the GitHub description in step
  with user-facing changes.
