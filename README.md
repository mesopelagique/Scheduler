# Scheduler

A 4D component that runs named tasks on configurable recurring schedules. Tasks can be defined in a JSON file (hot-reloaded on change) or added from code using Formula objects or method names. It also orchestrates Airflow-like **DAGs**: tasks linked by dependencies, executed in parallel workers with retries, trigger rules, data passing and a JSON run history.

When installed as a component, classes are accessed through the `cs.sched` namespace:

| Class | Full reference |
|---|---|
| `Schedule` | `cs.sched.Schedule` |
| `Scheduler` | `cs.sched.Scheduler` |
| `Dag` | `cs.sched.Dag` |
| `DagTask` | `cs.sched.DagTask` |
| `DagRun` | `cs.sched.DagRun` |
| `Monitor` | `cs.sched.Monitor` |

---

## Quick start

```4d
// Launch a background loop driven by a JSON file (non-blocking)
cs.sched.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
```

```4d
// Or run in-process with a Formula task (blocks — wrap in New process)
var $s := cs.sched.Scheduler.new(Null)
$s.addTask("ping"; cs.sched.Schedule.new("* * * * *"); Formula(MY_METHOD); False)
$s.runLoop()
```

```4d
// Or orchestrate a DAG: parallel branches, retries, failure alert
var $dag := cs.sched.Dag.new("etl")
$dag.addTask("extract_a"; "ETL_EXTRACT_A"; {retries: 2; retryDelay: 30})
$dag.addTask("extract_b"; "ETL_EXTRACT_B")
$dag.addTask("transform"; "ETL_TRANSFORM").after(["extract_a"; "extract_b"])
$dag.addTask("load"; "ETL_LOAD").after("transform")
$dag.addTask("alert"; "ETL_ALERT").after(["transform"; "load"]).rule("oneFailed")

var $run := $dag.run({env: "prod"}; Null)  // returns immediately
$run.wait(600)                             // block until done (or use run.state())
```

---

## cs.sched.Schedule

Defines when a recurring task runs and computes the next occurrence.

### Constructor

```4d
cs.sched.Schedule.new($config : Variant) : cs.sched.Schedule
```

`$config` accepts three forms:

| Form | Frequency set | Example |
|---|---|---|
| `Time` scalar | `Daily` at that time | `cs.sched.Schedule.new(Time("08:30:00"))` |
| `Text` (5-field cron) | `Cron` | `cs.sched.Schedule.new("0 8 * * *")` |
| `Object` | From object fields | `cs.sched.Schedule.new({frequency: "Daily"; ...})` |

#### Structured object shape

```json
{
  "frequency": "Hourly | Daily | Weekly | Monthly",
  "hourly":  { "every": 2, "startingAt": "08:00:00" },
  "daily":   { "every": 1, "hour": "09:00:00" },
  "weekly":  { "every": 1, "monday": { "active": true, "hour": "03:00:00" },
                           "friday":  { "active": true, "hour": "03:00:00" } },
  "monthly": { "every": 1, "hour": "02:00:00", "day": 1 }
}
```

Time values accept: a 4D `Time` scalar, an `Integer` (seconds from midnight), or a `Text` in `"HH:MM:SS"` or ISO `"...THH:MM:SS"` format.

`monthly.day`: `1`–`28` = that calendar day; `29` = last day of the month.

### Public API

#### `nextRun()` → Object

Returns the next occurrence as `{date: Date, time: Time, delaySeconds: Integer}`.

```4d
var $r := cs.sched.Schedule.new("0 8 * * *").nextRun()
// $r.date          → next date the task fires
// $r.time          → Time(28800)  (08:00:00)
// $r.delaySeconds  → seconds from now until that moment
```

#### `delaySeconds()` → Integer

Shorthand for `nextRun().delaySeconds`.

```4d
var $wait : Integer := cs.sched.Schedule.new(Time("09:00:00")).delaySeconds()
```

### Examples

```4d
// Daily at 08:30
var $s := cs.sched.Schedule.new(Time("08:30:00"))

// Every 2 hours starting from midnight
var $s := cs.sched.Schedule.new({frequency: "Hourly"; hourly: {every: 2; startingAt: "00:00:00"}})

// Every Wednesday and Friday at 03:00
var $s := cs.sched.Schedule.new({frequency: "Weekly"; weekly: {\
    every: 1;\
    wednesday: {active: True; hour: "03:00:00"};\
    friday:    {active: True; hour: "03:00:00"}}})

// First of every month at 02:00
var $s := cs.sched.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "02:00:00"; day: 1}})

// Last day of every month at midnight
var $s := cs.sched.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "00:00:00"; day: 29}})

// Standard 5-field cron — every weekday at 09:00
var $s := cs.sched.Schedule.new("0 9 * * 1-5")

// Every 15 minutes
var $s := cs.sched.Schedule.new("0,15,30,45 * * * *")
```

---

## cs.sched.Scheduler

Runs one or more named tasks, each on its own `cs.sched.Schedule`. Tasks come from a JSON file (re-read automatically when the file changes on disk) and/or from code via `addTask()`.

### Constructor

```4d
cs.sched.Scheduler.new($file : 4D.File | Null) : cs.sched.Scheduler
```

Pass a `4D.File` to enable JSON-driven tasks, or `Null` for code-only tasks.

| Property | Default | Description |
|---|---|---|
| `file` | — | JSON task file, or `Null` |
| `checkInterval` | `60` | Max seconds between `tick()` calls |

### `addTask()`

Add a task from code. Can be called before `start()` / `runLoop()`.

```4d
$scheduler.addTask($name : Text; $schedule : cs.sched.Schedule; $action : Variant; $persistent : Boolean)
```

| Parameter | Type | Description |
|---|---|---|
| `$name` | Text | Unique task name |
| `$schedule` | `cs.sched.Schedule` | When to run |
| `$action` | Text or Formula | Method name or `Formula(...)` object |
| `$persistent` | Boolean | See execution modes below |

### `start()`

Launches the tick loop in a separate background process (non-blocking). Intended for file-driven tasks. Formula tasks are process-local and require `runLoop()` instead.

```4d
cs.sched.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
```

### `runLoop()`

Runs the tick loop in the **current** process (blocks indefinitely). Required when tasks use `Formula` objects.

```4d
var $s := cs.sched.Scheduler.new(Null)
$s.addTask("cleanup"; cs.sched.Schedule.new("0 2 * * *"); Formula(CLEANUP_METHOD); False)
$s.runLoop()  // call inside New process
```

### `tick()` → Integer

Advances the scheduler by one step: reloads the JSON file if it changed, fires any overdue tasks, and returns the number of seconds until the next task is due. Useful for embedding the loop yourself.

---

## Task execution modes

| `persistent` | `$action` type | Execution |
|---|---|---|
| `True` | Text (method name) | `CALL WORKER(task.name; method)` — worker persists between runs |
| `False` | Text (method name) | `New process(method; ...)` — fresh process each time |
| Either | Formula object | `formula.call()` in the current process (synchronous) |

---

## DAG orchestration

`cs.sched.Dag` runs a set of tasks linked by dependencies — like an Apache Airflow DAG. Independent branches execute **in parallel** (one 4D worker per task, coordinated by an orchestrator worker), failed tasks **retry**, **trigger rules** decide what runs after a failure, every task receives the **results of its upstream tasks**, and each run writes a **JSON history file**.

### Building a DAG

From code (fluent — supports Formula objects):

```4d
var $dag := cs.sched.Dag.new("etl")
$dag.addTask("extract"; "MY_EXTRACT"; {retries: 2; retryDelay: 30})
$dag.addTask("transform"; "MY_TRANSFORM").after("extract")
$dag.addTask("load"; "MY_LOAD").after("transform").retry(1; 10)
$dag.addTask("notify"; Formula(MY_NOTIFY($1)); Null).after("load").rule("allDone")
```

Or declaratively (same shape as the JSON form — method names only):

```4d
var $dag := cs.sched.Dag.new({name: "etl"; tasks: [\
    {name: "extract"; method: "MY_EXTRACT"; retries: 2; retryDelay: 30}; \
    {name: "transform"; method: "MY_TRANSFORM"; dependsOn: ["extract"]}; \
    {name: "load"; method: "MY_LOAD"; dependsOn: ["transform"]}]})
```

`addTask($name; $action; $options)` returns the `cs.sched.DagTask`, so options can be set either through the options object (`dependsOn`, `retries`, `retryDelay`, `triggerRule`, `timeoutSeconds`, `params`) or through the chainable helpers `.after()`, `.retry()`, `.rule()`, `.with()`.

| Dag property | Default | Description |
|---|---|---|
| `maxParallel` | `0` | Max tasks running at once (`0` = unlimited) |
| `allowConcurrentRuns` | `False` | When scheduled: skip an occurrence while the previous run is still going |
| `params` | `{}` | Default run params (JSON-safe) |
| `historyFolder` | `Null` | Where run logs go (default `Logs/dag_runs/<name>/`) |

### Validation

`$dag.validate()` returns `{success: Boolean; errors: Collection}`. It rejects duplicate task names, unknown or self dependencies, missing actions, unknown trigger rules — and **cycles** (Kahn's algorithm; the error names the tasks involved). `run()` validates automatically and returns `Null` when the definition is invalid (errors stay in `$dag.lastValidation`).

### Running

```4d
var $run := $dag.run($params; $options)  // cs.sched.DagRun, or Null if invalid
```

`$options.mode`:

| Mode | Behavior |
|---|---|
| `"parallel"` (default) | Returns immediately. Each task runs in its own worker; independent branches overlap. |
| `"inline"` | Runs every task sequentially in the current process and blocks until done. Deterministic — handy for tests and debugging. |

The returned `cs.sched.DagRun` is safe to use from any process:

| Member | Description |
|---|---|
| `wait($timeoutSeconds)` → Boolean | Block until the run ends (`<= 0` = wait forever) |
| `state()` → Text | `"running"` \| `"success"` \| `"failed"` \| `"canceled"` |
| `isFinished()` → Boolean | |
| `info()` → Object | Snapshot: per-task `{state; attempts; startedAt; endedAt; durationMs; error}` |
| `result($taskName)` → Variant | A finished task's return value (after the run ends) |
| `cancel()` | Abort running tasks, skip the rest, end as `"canceled"` |

The run is `"failed"` iff at least one task ended `"failed"`; rule-based skips alone do not fail a run.

### Task context and data passing (XCom-style)

Every task action receives one parameter (`$1` for formulas, the parameter of `EXECUTE METHOD` for methods):

```json
{
  "run":      { "id": "...", "dagName": "etl", "trigger": "manual", "startedAt": "...", "attempt": 1 },
  "task":     { "name": "transform", "retries": 0 },
  "params":   { },
  "upstream": { "extract": { "state": "success", "result": { } } }
}
```

- `params` merge order: dag params ← task params ← run-time `$params` (rightmost wins).
- `upstream` lists the **direct** dependencies with their state and return value.
- A task's **return value** is stored and handed to its downstream tasks, and written to the history log — so it must be JSON-compatible (no formulas, pointers or pictures).

```4d
// method MY_TRANSFORM
#DECLARE($ctx : Object) : Object
var $rows := $ctx.upstream.extract.result.rows
return {rows: $rows*2}
```

### Trigger rules

Per task: `triggerRule` option or `.rule()`. Default `allSuccess`.

| Rule | Runs when | Skipped/propagated when |
|---|---|---|
| `allSuccess` | every upstream succeeded | any upstream failed or was skipped → `upstreamFailed` |
| `allDone` | every upstream finished (any outcome) | never |
| `oneSuccess` | as soon as one upstream succeeds | all done, none succeeded → `skipped` |
| `oneFailed` | as soon as one upstream fails | all done, none failed → `skipped` |
| `noneFailed` | all done and none failed (skips OK) | any upstream failed → `upstreamFailed` |

Skips cascade: a task marked `upstreamFailed` counts as failed for its own `allSuccess` consumers, so the run always terminates.

Task states: `pending` → (`queued`) → `running` ↔ `retryWait` → `success` | `failed`, plus `skipped` and `upstreamFailed`.

### Retries and timeouts

- `retries`: extra attempts after a failure (`{retries: 2}` = up to 3 attempts). `retryDelay` seconds between attempts. The delay runs inside the task's own worker — the orchestrator and other branches are never blocked.
- `timeoutSeconds`: per-attempt budget. A dedicated timer worker aborts the stuck attempt (best-effort, ~1 s granularity) and the failure goes through the normal retry logic with error `"timeout after Ns"`. Set it on long tasks: a task that dies without reporting back **and** has no timeout would leave the run waiting forever (`wait($timeout)` + `cancel()` are the caller-side escape hatch).

### Run history

Each run writes `<runId>.json` — once at start (`"running"`, for crash visibility) and once at the end — to `dag.historyFolder` or `Logs/dag_runs/<dagName>/` by default:

```json
{
  "runId": "etl_20260612_063947_45757197", "dag": "etl", "state": "success",
  "trigger": "manual", "params": {"env": "prod"},
  "startedAt": "2026-06-12T06:39:47.123Z", "endedAt": "2026-06-12T06:39:52.444Z", "durationMs": 5321,
  "tasks": [
    { "name": "extract", "state": "success", "attempts": 3, "retries": 2,
      "startedAt": "...", "endedAt": "...", "durationMs": 200, "error": null, "result": {"rows": 120} }
  ]
}
```

### Scheduling DAGs

From code:

```4d
var $sched := cs.sched.Scheduler.new(Null)
$sched.addDag($dag; cs.sched.Schedule.new("0 2 * * *"); {env: "prod"})
$sched.runLoop()  // or start() for method-only DAGs from a JSON file
```

Or from `schedule.json` with a top-level `"dags"` array (see below). Each occurrence fires `dag.run()` (non-blocking). While a run is still going, new occurrences are skipped unless the dag sets `allowConcurrentRuns: true`.

### Caveats

- DAGs built with **Formula tasks** belong to the process that created them: schedule them with `runLoop()` (like formula tasks), or run them directly with `run()`.
- Task **results must be JSON-compatible**; non-serializable results are logged as `"<not serializable>"`.
- Timeout enforcement is best-effort; aborted code stops between statements, so make long tasks idempotent.

---

## Monitoring

`cs.sched.Monitor` is a read-only facade over live runs, run history and scheduler state — and it ships with a **web dashboard**.

### Data API

```4d
var $monitor := cs.sched.Monitor.new($scheduler; Null)  // both args optional
```

| Function | Returns |
|---|---|
| `liveRuns()` | In-flight runs (every `DagRun` registers its shared status mirror in `Storage` while running) |
| `runs($dag; $limit)` / `lastRun($dag)` | Parsed run-history documents, newest first |
| `stats($dag; $limit)` | `{total; success; failed; canceled; successRate; avgDurationMs; lastState; failureStreak}` |
| `snapshot()` | Full dashboard payload: `{now; scheduled; live; dags}` |
| `trigger($dag; $params)` → `cs.sched.DagRun` | Manual run of a DAG registered on the scheduler |
| `cancelRun($runId)` → Boolean | Cancel a live run by id, from any process, no `DagRun` handle needed |

Pass the `cs.sched.Scheduler` to get schedule/next-run info in `snapshot()` and enable `trigger()`; pass a custom history root (`4D.Folder`) when your DAGs use a custom `historyFolder` (default `Logs/dag_runs/`).

### Web dashboard

`handle($url)` routes dashboard requests and returns `{status; contentType; body}`. Wire it to the host web server:

```4d
// On Web Connection database method
#DECLARE($url : Text; $header : Text; $clientIP : Text; $serverIP : Text; $user : Text; $pw : Text)
If ($url = "/scheduler@")
	var $r : Object := cs.sched.Monitor.new(Null; Null).handle($url)
	WEB SEND TEXT($r.body; $r.contentType)
End if
```

Then open `http://localhost/scheduler`:

| Route | Serves |
|---|---|
| `/scheduler` | Dashboard page (bundled at `Resources/monitor/index.html`) — auto-refreshing metric cards, scheduled entries with next-run countdown + trigger buttons, live runs with per-task Gantt + cancel, per-DAG stats and run history |
| `/scheduler/api/status` | `snapshot()` JSON |
| `/scheduler/api/runs/<dag>` | Run history JSON |
| `/scheduler/api/trigger/<dag>` | Start a manual run → `{ok; runId}` |
| `/scheduler/api/cancel/<runId>` | Cancel a live run → `{ok}` |

---

## schedule.json

The JSON file is read once on startup and re-read automatically whenever its size or modification date changes. Tasks disabled via `"enabled": false` are silently skipped. Re-loading a file preserves the already-computed next-run time for existing tasks so the clock is not reset.

```json
{
  "tasks": [
    {
      "name": "DailySync",
      "enabled": true,
      "persistent": true,
      "method": "MY_4D_METHOD",
      "schedule": {
        "frequency": "Daily",
        "daily": { "hour": "08:00:00" }
      }
    },
    {
      "name": "HourlyReport",
      "enabled": true,
      "persistent": false,
      "method": "MY_HOURLY_METHOD",
      "schedule": "0 * * * *"
    },
    {
      "name": "WeeklyBackup",
      "enabled": true,
      "persistent": true,
      "method": "MY_BACKUP_METHOD",
      "schedule": {
        "frequency": "Weekly",
        "weekly": {
          "every": 1,
          "sunday": { "active": true, "hour": "02:00:00" }
        }
      }
    }
  ]
}
```

The `"schedule"` value is either a structured object (same shape as the `cs.sched.Schedule` constructor object form) or a cron string.

### Scheduled DAGs

A top-level `"dags"` array schedules whole DAGs alongside plain tasks. The DAG definition is either inline (`"dag"`) or in its own file (`"dagFile"`, resolved relative to the schedule.json folder — an Airflow-style `dags/` folder works well). Invalid definitions (cycles, unknown dependencies…) are skipped without breaking the loop.

```json
{
  "dags": [
    {
      "name": "etl",
      "enabled": true,
      "schedule": "0 2 * * *",
      "dag": {
        "maxParallel": 4,
        "tasks": [
          { "name": "extract_a", "method": "ETL_EXTRACT_A", "retries": 2, "retryDelay": 30 },
          { "name": "extract_b", "method": "ETL_EXTRACT_B" },
          { "name": "transform", "method": "ETL_TRANSFORM", "dependsOn": ["extract_a", "extract_b"] },
          { "name": "load", "method": "ETL_LOAD", "dependsOn": ["transform"], "timeoutSeconds": 600 },
          { "name": "alert", "method": "ETL_ALERT", "dependsOn": ["transform", "load"], "triggerRule": "oneFailed" }
        ]
      }
    },
    {
      "name": "sync",
      "enabled": true,
      "schedule": { "frequency": "Daily", "daily": { "hour": "06:00:00" } },
      "dagFile": "dags/sync.json"
    }
  ]
}
```

---

## Missed-run handling

Each task stores its expected next-run timestamp. On every `tick()`, if `now >= expected` the task fires immediately regardless of how late the check arrived, then the timestamp advances to the following occurrence. Starting the scheduler does **not** back-fire tasks whose time has already passed; they simply wait for their next occurrence.

---

## Cron expression reference

Standard 5-field syntax: `minute  hour  day-of-month  month  day-of-week`

| Field | Range | Special |
|---|---|---|
| minute | 0–59 | |
| hour | 0–23 | |
| day-of-month | 1–31 | |
| month | 1–12 | |
| day-of-week | 0–7 | 0 and 7 both mean Sunday |

Supports `*`, ranges (`1-5`), lists (`0,15,30,45`), and step values (`*/2`, `1-5/2`). When both day-of-month and day-of-week are specified (not `*`), a day matches if **either** condition is true (standard cron OR semantics).
