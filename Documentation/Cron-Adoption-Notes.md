# Cron Adoption Notes (What Was Copied Into Scheduler)

This document explains what ideas were taken from the Cron project, how they were adapted in Scheduler, and what remains Scheduler-specific.

## Scope

Source compared: Cron project daemon/manager behavior.
Target: Scheduler task + DAG engine.

This is idea-level and behavior-level reuse, not a line-by-line code port.

## Direct Cron Implementation Links

Core Cron manager and execution flow:
- [Cron/src/Project/Sources/Classes/Cron.4dm](Cron/src/Project/Sources/Classes/Cron.4dm#L94) starts the manager worker (DaemonManager).
- [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L65) checks worker existence + next-run timing.
- [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L69) resets executing flag when worker is missing (crash/abort recovery path).
- [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L72) prevents overlap while daemon is still executing.
- [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L81) launches daemon worker through DaemonExecutor.
- [Cron/src/Project/Sources/Methods/DaemonExecutor.4dm](Cron/src/Project/Sources/Methods/DaemonExecutor.4dm#L23) sets executing flag before run.
- [Cron/src/Project/Sources/Methods/DaemonExecutor.4dm](Cron/src/Project/Sources/Methods/DaemonExecutor.4dm#L33) updates next launch time after run.
- [Cron/src/Project/Sources/Methods/DaemonExecutor.4dm](Cron/src/Project/Sources/Methods/DaemonExecutor.4dm#L34) clears executing flag after run.
- [Cron/src/Project/Sources/Classes/Cron.4dm](Cron/src/Project/Sources/Classes/Cron.4dm#L144) central method used to set executing flag.

## What Was Copied From Cron

### 1) Worker-liveness based crash detection

Copied idea:
- If a task/daemon is marked executing, but its worker process no longer exists, treat it as an abnormal stop and reconcile state.

Where implemented in Scheduler:
- Liveness watcher worker: [Scheduler/Project/Sources/Methods/_DAG_LIVENESS_WATCH.4dm](Scheduler/Project/Sources/Methods/_DAG_LIVENESS_WATCH.4dm#L12)
- Orchestrator callback routing: [Scheduler/Project/Sources/Methods/_DAG_ORCH_CB.4dm](Scheduler/Project/Sources/Methods/_DAG_ORCH_CB.4dm#L23)
- Liveness reconciliation logic: [Scheduler/Project/Sources/Classes/DagRun.4dm](Scheduler/Project/Sources/Classes/DagRun.4dm#L417)

Cron source links for this copied idea:
- Missing worker + stale executing reset: [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L65)
- Executing flag lifecycle: [Cron/src/Project/Sources/Methods/DaemonExecutor.4dm](Cron/src/Project/Sources/Methods/DaemonExecutor.4dm#L23)

How it behaves now:
- DagRun dispatches a periodic liveness probe for each running attempt.
- If worker PID is missing before completion callback, attempt is failed with structured reason kind "workerMissing".
- Existing retry policy continues from there (if retries remain).

### 2) Overlap protection mindset

Copied idea:
- Avoid duplicate/overlapping runs for same scheduled unit.

Where implemented in Scheduler:
- Existing DAG overlap gate (already present): [Scheduler/Project/Sources/Classes/Scheduler.4dm](Scheduler/Project/Sources/Classes/Scheduler.4dm#L276)
- New strict shared lease option (added): [Scheduler/Project/Sources/Classes/Scheduler.4dm](Scheduler/Project/Sources/Classes/Scheduler.4dm#L378) and [Scheduler/Project/Sources/Classes/Scheduler.4dm](Scheduler/Project/Sources/Classes/Scheduler.4dm#L403)

Cron source links for this copied idea:
- Manager skips launch while daemon still executing: [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L72)
- Daemon launch path (single launcher for named worker): [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L81)

How it behaves now:
- Default behavior remains previous Scheduler overlap check.
- Optional strictOverlapLock adds cross-loop lease to reduce race-based duplicate starts.

### 3) Best-effort self-healing of execution flags/state

Copied idea:
- Execution state should be corrected when runtime reality (process exists or not) disagrees with state flag.

Where implemented in Scheduler:
- Runtime reconciliation: [Scheduler/Project/Sources/Classes/DagRun.4dm](Scheduler/Project/Sources/Classes/DagRun.4dm#L417)
- Startup reconciliation for stale "running" histories: [Scheduler/Project/Sources/Classes/Scheduler.4dm](Scheduler/Project/Sources/Classes/Scheduler.4dm#L309)

Cron source links for this copied idea:
- Runtime correction when process is gone: [Cron/src/Project/Sources/Methods/DaemonManager.4dm](Cron/src/Project/Sources/Methods/DaemonManager.4dm#L69)
- Central executing flag mutation API: [Cron/src/Project/Sources/Classes/Cron.4dm](Cron/src/Project/Sources/Classes/Cron.4dm#L144)

How it behaves now:
- Runtime: missing worker while task is running/retryWait -> failed attempt + retry path.
- Startup (when enabled): old run logs still marked running are rewritten to recovered failed/skipped terminal states.

## What Was Adapted (Not Directly Copied)

### 1) Structured failure metadata

Scheduler adds richer diagnostic payloads:
- errorDetails.kind (timeout, workerMissing, exception)
- detailed exception list from Last errors

Files:
- [Scheduler/Project/Sources/Methods/_DAG_EXEC_TASK.4dm](Scheduler/Project/Sources/Methods/_DAG_EXEC_TASK.4dm)
- [Scheduler/Project/Sources/Classes/DagRun.4dm](Scheduler/Project/Sources/Classes/DagRun.4dm)

### 2) Event observer hook for orchestration lifecycle

Scheduler adds optional observer callback method per DAG:
- Dag.observerMethod
- DagRun emits task_dispatched, task_started, task_success, task_retry_scheduled, task_failed, task_worker_missing, run_finished

Files:
- [Scheduler/Project/Sources/Classes/Dag.4dm](Scheduler/Project/Sources/Classes/Dag.4dm)
- [Scheduler/Project/Sources/Classes/DagRun.4dm](Scheduler/Project/Sources/Classes/DagRun.4dm)

### 3) DAG-level resilience model

Unlike Cron's lightweight daemon loop, Scheduler integrates the copied ideas inside a DAG state machine with:
- retries + retryDelay
- trigger rules
- timeout workers
- history documents
- parallel orchestrator model

Primary file:
- [Scheduler/Project/Sources/Classes/DagRun.4dm](Scheduler/Project/Sources/Classes/DagRun.4dm)

## What Was Not Copied From Cron

- Cron interval parser/daemon API was not transplanted as-is.
- Cron internal class structure was not mirrored 1:1.
- Scheduler keeps its own DAG-first architecture and JSON/history schema.

## Configuration Flags Added In Scheduler

In Scheduler class:
- strictOverlapLock: Boolean (default False)
- recoveryEnabled: Boolean (default False)
- recoveryMode: Text (default "failRunning")

Files:
- [Scheduler/Project/Sources/Classes/Scheduler.4dm](Scheduler/Project/Sources/Classes/Scheduler.4dm)
- [Scheduler/Project/Sources/Methods/_SCHEDULER_LOOP.4dm](Scheduler/Project/Sources/Methods/_SCHEDULER_LOOP.4dm)

## Practical Summary

Copied from Cron:
- Process-liveness reconciliation
- Anti-overlap intent
- Self-healing when execution state is stale

Implemented in Scheduler style:
- Through DagRun orchestration callbacks, retries, and run-history persistence
- With optional startup recovery and optional strict lease locking
- With extra observability not present in Cron
