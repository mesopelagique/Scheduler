# Scheduler

Runs named tasks and DAGs, each on its own cs.sched.Schedule. Tasks come from a JSON file (hot-reloaded on change) and/or from code (addTask / addDag).

## Description

### Constructor

```4d
cs.sched.Scheduler.new($file : 4D.File | Null) : cs.sched.Scheduler
```

Pass a `4D.File` (schedule.json) for file-driven tasks, or `Null` for code-only use. The file is re-read automatically when its size or modification date changes; reloading preserves the already-computed next-run times (and running DAG handles) so the clock is never reset.

### Properties

| Property | Default | Description |
|---|---|---|
| `file` | — | JSON task file, or `Null` |
| `checkInterval` | `60` | Max seconds between `tick()` calls (also how fast file changes are picked up) |

### Functions

#### addTask( name ; schedule ; action ; persistent )

Adds a task from code. `action`: method name (`Text`) or `Formula` object.

| `persistent` | `action` | Execution |
|---|---|---|
| `True` | method name | `CALL WORKER(name; method)` — worker persists between runs |
| `False` | method name | `New process(method; ...)` — fresh process each time |
| either | Formula | `formula.call()` in the current process (synchronous) |

#### addDag( dag : cs.sched.Dag ; schedule : cs.sched.Schedule ; params : Object )

Schedules a DAG: every occurrence fires `dag.run(params; {trigger: "schedule"})` (non-blocking). While a run is still going, new occurrences are skipped unless the dag sets `allowConcurrentRuns := True`. DAGs with Formula tasks follow the same rule as formula tasks: use `runLoop()`, not `start()`.

#### start()

Launches the tick loop in a separate background process (non-blocking). For file-driven tasks/DAGs.

#### runLoop()

Runs the tick loop in the **current** process (blocks indefinitely). Required when tasks or DAGs use Formula objects — wrap in your own `New process`.

#### tick() : Integer

Advances one step: reloads the JSON file if it changed, fires overdue tasks/DAGs, returns the seconds until the next one is due. Useful for embedding the loop yourself.

### schedule.json

Two top-level arrays — `"tasks"` (plain scheduled tasks) and `"dags"` (scheduled DAGs, inline `"dag"` definition or `"dagFile"` path relative to the schedule.json folder). Entries with `"enabled": false` and invalid DAG definitions (cycles, unknown dependencies…) are skipped without breaking the loop.

```json
{
  "tasks": [
    { "name": "DailySync", "enabled": true, "persistent": true,
      "method": "MY_4D_METHOD",
      "schedule": { "frequency": "Daily", "daily": { "hour": "08:00:00" } } }
  ],
  "dags": [
    { "name": "etl", "enabled": true, "schedule": "0 2 * * *",
      "dag": { "tasks": [
        { "name": "extract", "method": "ETL_EXTRACT" },
        { "name": "load", "method": "ETL_LOAD", "dependsOn": ["extract"] } ] } },
    { "name": "sync", "enabled": true, "schedule": "0 6 * * *", "dagFile": "dags/sync.json" }
  ]
}
```

### Missed-run handling

Each task stores its expected next-run timestamp. On every `tick()`, if `now >= expected` the task fires immediately regardless of how late the check arrived, then the timestamp advances. Starting the loop does **not** back-fire tasks whose time already passed; they wait for the next occurrence.

## Example

```4d
// File-driven, background (non-blocking)
cs.sched.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
```

```4d
// Code-driven, with a DAG (blocks - wrap in New process)
var $s : cs.sched.Scheduler := cs.sched.Scheduler.new(Null)

$s.addTask("ping"; cs.sched.Schedule.new("* * * * *"); Formula(MY_METHOD); False)

var $dag : cs.sched.Dag := cs.sched.Dag.new("etl")
$dag.addTask("extract"; "ETL_EXTRACT"; Null)
$dag.addTask("load"; "ETL_LOAD").after("extract")
$s.addDag($dag; cs.sched.Schedule.new("0 2 * * *"); {env: "prod"})

$s.runLoop()
```
