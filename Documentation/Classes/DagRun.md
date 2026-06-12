# DagRun

One execution instance of a cs.sched.Dag. Created by Dag.run() — exposes wait/state/info/result/cancel, safe from any process.

## Description

Do not instantiate directly: `cs.sched.Dag.run()` creates and starts it.

In **parallel** mode the run is driven by one orchestrator worker (`DagOrch_<runId>`) plus one worker per task (`DagTask_<runId>_<taskName>`); independent branches overlap, retry delays sleep in the task's own worker, and tasks with a `timeoutSeconds` get a timer worker that aborts stuck attempts. In **inline** mode every task runs sequentially in the current process and `Dag.run()` only returns once the run is finished.

Other processes observe the run through a shared mirror; the end of the run is announced through a signal, which is what `wait()` blocks on.

### Task states

`pending` → (`queued`) → `running` ↔ `retryWait` → `success` | `failed`, plus `skipped` (trigger rule decided not to run, or the run was canceled) and `upstreamFailed` (an `allSuccess`/`noneFailed` dependency failed — cascades). The run state is `"failed"` iff at least one task ended `"failed"`; rule-based skips alone do not fail a run.

### Properties

| Property | Type | Description |
|---|---|---|
| `runId` | Text | `<dagName>_<YYYYMMDD>_<HHMMSS>_<ms>` — also the history file name |
| `trigger` | Text | `"manual"` or `"schedule"` |
| `mode` | Text | `"parallel"` or `"inline"` |
| `dag` | cs.sched.Dag | The definition this run executes |

### Functions (safe from any process)

#### wait( timeoutSeconds : Real ) : Boolean

Blocks until the run ends; `<= 0` waits indefinitely. Returns `True` when the run is finished.

#### state() : Text

`"running"` | `"success"` | `"failed"` | `"canceled"`.

#### isFinished() : Boolean

#### info() : Object

Deep snapshot: `{runId; dag; trigger; state; startedAt; endedAt; tasks: {taskName: {state; attempts; startedAt; endedAt; durationMs; error}}}`.

#### result( taskName : Text ) : Variant

A finished task's return value (available once the run is finished). Results must be JSON-compatible.

#### cancel()

Aborts running tasks, marks non-terminal tasks `skipped`, ends the run as `"canceled"`.

### Run history

Each run writes `<runId>.json` to `dag.historyFolder` (default `Logs/dag_runs/<dagName>/`) — once at start (`"running"`, crash visibility) and once at the end — with run state, timestamps, duration and per-task `{state; attempts; retries; startedAt; endedAt; durationMs; error; result}`.

## Example

```4d
var $run : cs.sched.DagRun := $dag.run(Null; Null)  // parallel, returns immediately

If ($run.wait(120))
	Case of
		: ($run.state() = "success")
			var $rows : Integer := $run.result("load").rows
		: ($run.state() = "failed")
			var $info : Object := $run.info()
			// inspect $info.tasks for the failed task's error and attempts
	End case
Else
	$run.cancel()  // still going after 2 min: give up
End if
```
