# Scheduler

A 4D component that runs named tasks on configurable recurring schedules. Tasks can be defined in a JSON file (hot-reloaded on change) or added from code using Formula objects or method names.

When installed as a component, classes are accessed through the `cs.schred` namespace:

| Class | Full reference |
|---|---|
| `Schedule` | `cs.schred.Schedule` |
| `Scheduler` | `cs.schred.Scheduler` |

---

## Quick start

```4d
// Launch a background loop driven by a JSON file (non-blocking)
cs.schred.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
```

```4d
// Or run in-process with a Formula task (blocks — wrap in New process)
var $s := cs.schred.Scheduler.new(Null)
$s.addTask("ping"; cs.schred.Schedule.new("* * * * *"); Formula(MY_METHOD); False)
$s.runLoop()
```

---

## cs.schred.Schedule

Defines when a recurring task runs and computes the next occurrence.

### Constructor

```4d
cs.schred.Schedule.new($config : Variant) : cs.schred.Schedule
```

`$config` accepts three forms:

| Form | Frequency set | Example |
|---|---|---|
| `Time` scalar | `Daily` at that time | `cs.schred.Schedule.new(Time("08:30:00"))` |
| `Text` (5-field cron) | `Cron` | `cs.schred.Schedule.new("0 8 * * *")` |
| `Object` | From object fields | `cs.schred.Schedule.new({frequency: "Daily"; ...})` |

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
var $r := cs.schred.Schedule.new("0 8 * * *").nextRun()
// $r.date          → next date the task fires
// $r.time          → Time(28800)  (08:00:00)
// $r.delaySeconds  → seconds from now until that moment
```

#### `delaySeconds()` → Integer

Shorthand for `nextRun().delaySeconds`.

```4d
var $wait : Integer := cs.schred.Schedule.new(Time("09:00:00")).delaySeconds()
```

### Examples

```4d
// Daily at 08:30
var $s := cs.schred.Schedule.new(Time("08:30:00"))

// Every 2 hours starting from midnight
var $s := cs.schred.Schedule.new({frequency: "Hourly"; hourly: {every: 2; startingAt: "00:00:00"}})

// Every Wednesday and Friday at 03:00
var $s := cs.schred.Schedule.new({frequency: "Weekly"; weekly: {\
    every: 1;\
    wednesday: {active: True; hour: "03:00:00"};\
    friday:    {active: True; hour: "03:00:00"}}})

// First of every month at 02:00
var $s := cs.schred.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "02:00:00"; day: 1}})

// Last day of every month at midnight
var $s := cs.schred.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "00:00:00"; day: 29}})

// Standard 5-field cron — every weekday at 09:00
var $s := cs.schred.Schedule.new("0 9 * * 1-5")

// Every 15 minutes
var $s := cs.schred.Schedule.new("0,15,30,45 * * * *")
```

---

## cs.schred.Scheduler

Runs one or more named tasks, each on its own `cs.schred.Schedule`. Tasks come from a JSON file (re-read automatically when the file changes on disk) and/or from code via `addTask()`.

### Constructor

```4d
cs.schred.Scheduler.new($file : 4D.File | Null) : cs.schred.Scheduler
```

Pass a `4D.File` to enable JSON-driven tasks, or `Null` for code-only tasks.

| Property | Default | Description |
|---|---|---|
| `file` | — | JSON task file, or `Null` |
| `checkInterval` | `60` | Max seconds between `tick()` calls |

### `addTask()`

Add a task from code. Can be called before `start()` / `runLoop()`.

```4d
$scheduler.addTask($name : Text; $schedule : cs.schred.Schedule; $action : Variant; $persistent : Boolean)
```

| Parameter | Type | Description |
|---|---|---|
| `$name` | Text | Unique task name |
| `$schedule` | `cs.schred.Schedule` | When to run |
| `$action` | Text or Formula | Method name or `Formula(...)` object |
| `$persistent` | Boolean | See execution modes below |

### `start()`

Launches the tick loop in a separate background process (non-blocking). Intended for file-driven tasks. Formula tasks are process-local and require `runLoop()` instead.

```4d
cs.schred.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
```

### `runLoop()`

Runs the tick loop in the **current** process (blocks indefinitely). Required when tasks use `Formula` objects.

```4d
var $s := cs.schred.Scheduler.new(Null)
$s.addTask("cleanup"; cs.schred.Schedule.new("0 2 * * *"); Formula(CLEANUP_METHOD); False)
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

The `"schedule"` value is either a structured object (same shape as the `cs.schred.Schedule` constructor object form) or a cron string.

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
