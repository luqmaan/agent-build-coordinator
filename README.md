# Agent Build Coordinator

The Agent Build Coordinator is a single-host build and deploy lane for shared coding sessions.

It exists for projects where several agents or shell sessions work in one repo and one machine is the deploy authority. Instead of letting each session build or restart services on its own, the coordinator serializes the lane and records what shipped.

## What It Does

At runtime there are three main pieces:

- `daemon.ts` starts the daemon
- `server.ts` tracks sessions, requests, queueing, and state
- `cli.ts` is the command interface agents use

The daemon accepts build requests over a Unix socket and coordinates them on one host. In practice it does the following:

- allows only one build or deploy at a time
- coalesces bursts of requests into one build
- attaches multiple sessions to the same running build when they want the same result
- skips work when the current commit is already deployed
- cancels stale work when a newer commit supersedes it
- queues new builds behind an active deploy when needed
- writes durable state, event history, and build history
- exposes Prometheus metrics

That gives the machine one source of truth for current status, recent history, and the last successful or failed deploy.

## Agent Workflow

The coordinator only works if agents follow one deploy path and avoid manual framework restarts.

The common rules are:

- commit before building in shared-host workflows
- use `node cli.ts build --wait` for real builds and deploys
- use `node cli.ts status` to see current state
- use `bash scripts/build-status.sh --log` only when you need the last build log output
- do not automatically rerun a build that was cancelled or superseded
- keep edits scoped to the task and let the coordinator serialize the deploy lane

### Command bans

This repo can also block raw framework commands for agent-issued shells:

- `npm run build`
- `npm run dev`
- `npm run start`
- framework-specific build or start commands you define in `blockedCommands`

Those bans are enforced through `hook.ts`, which runs as a `pre-bash` hook. The hook loads `blockedCommands` from `coordinator.config.ts` and exits with code `2` when a blocked command matches.

This is a guardrail, not a security boundary. It only applies to sessions that go through the hook.

### Example agent instructions

```md
## Shared Build Lane

- This repo deploys from one shared host.
- Commit before building so another session does not overwrite uncommitted work.
- Never run raw framework build or start commands.
- Always deploy with `node cli.ts build --wait`.
- Check lane status with `node cli.ts status`.
- Use `bash scripts/build-status.sh --log` only when you need the last build log.
- If a build is superseded, do not immediately rerun it unless the task still needs a deploy.
```

## Config-Driven Deploys

All project-specific behavior lives in `coordinator.config.ts`.

A typical successful run looks like this:

1. Run one or more build steps.
2. Validate the artifact with explicit file checks.
3. Stage the finished artifact in a release location.
4. Run an optional canary on an isolated local port selected by config or at runtime.
5. Swap traffic or restart the service.
6. Run service guards and health checks.
7. Roll back if post-deploy verification fails.
8. Run best-effort cleanup or notification hooks.

The coordinator owns that whole lane, not just the initial build command.

## When To Use It

This pattern is a good fit when:

- one host or one environment is the real deployment target
- several humans or agents share that target
- builds are slow enough that duplicate work hurts
- deploy overlap is risky
- you want local history of what shipped

It is usually the wrong tool when:

- each agent already has an isolated sandbox or preview environment
- production deploys never build locally
- CI is the only deploy authority
- you need distributed scheduling across many machines

## Installation Notes

If you want to reuse the pattern, the basic steps are:

1. Pick one blessed build or deploy command.
2. Move the build and deploy logic into config instead of agent prompts.
3. Define artifact validation so the daemon can reject incomplete builds.
4. Use a release directory plus atomic cutover, or another deploy strategy the daemon can own.
5. Add canary and health checks before and after cutover.
6. Run the daemon under systemd or another real supervisor.
7. Write explicit agent instructions so everyone uses the same lane.

For a packaged installation, a clean layout is:

- `XDG_RUNTIME_DIR/<name>` or `/run/<name>` for sockets and transient status
- `XDG_STATE_HOME/<name>` or `/var/lib/<name>` for durable state and history
- `/var/log/<name>` for log files

The sample config and sample systemd unit in this repo use neutral placeholders. Replace them with your own service names, paths, and health-check endpoints.

## Useful Commands

```bash
node cli.ts status
node cli.ts status --json
node cli.ts build --wait
node cli.ts cancel
node cli.ts history
node cli.ts events
bash scripts/build-status.sh --log
```
