# Monitor

Read-only monitoring facade over live DAG runs, run history and scheduler state — plus a tiny HTTP router serving the bundled web dashboard.

## Description

### Constructor

```4d
cs.sched.Monitor.new($scheduler : cs.sched.Scheduler; $historyRoot : 4D.Folder) : cs.sched.Monitor
```

Both parameters are optional (`Null`):

- `$scheduler` — enables `snapshot()` schedule entries and `trigger()`.
- `$historyRoot` — root of the per-DAG history folders (default `Logs/dag_runs/`). Pass it when your DAGs use a custom `historyFolder`.

### Properties

| Property | Default | Description |
|---|---|---|
| `scheduler` | `Null` | The observed `cs.sched.Scheduler` |
| `historyRoot` | `Logs/dag_runs/` | Where run-history JSON files are read from |
| `basePath` | `"/scheduler"` | URL prefix stripped by `handle()` |

### Data API

| Function | Returns |
|---|---|
| `liveRuns() : Collection` | In-flight runs from the Storage registry: `{runId; dag; trigger; mode; state; startedAt; tasks: {…}}`, newest first |
| `runs($dag ; $limit) : Collection` | Parsed history documents, newest first (default limit 20) |
| `lastRun($dag) : Object` | Newest history document, or `Null` |
| `stats($dag ; $limit) : Object` | `{total; success; failed; canceled; successRate; avgDurationMs; lastState; failureStreak}` |
| `dagNames() : Collection` | Every DAG known to history, live runs or the scheduler |
| `snapshot() : Object` | Full dashboard payload `{now; scheduled; live; dags}` |
| `trigger($dag ; $params) : cs.sched.DagRun` | Manual run of a DAG registered on the scheduler (`Null` if unknown) |
| `cancelRun($runId) : Boolean` | Cancel a live run by id — works from any process, no `DagRun` object needed |

Live runs are discoverable because every `DagRun` registers its shared status mirror in a `Storage` registry on creation and removes it when the run ends; history files remain the durable record.

### Web API

`handle($url : Text) : Object` routes a request and returns `{status: Integer; contentType: Text; body: Text}` — wire it to the host web server, e.g. in the `On Web Connection` database method:

```4d
// On Web Connection
#DECLARE($url : Text; $header : Text; $clientIP : Text; $serverIP : Text; $user : Text; $pw : Text)
If ($url = "/scheduler@")
	var $r : Object := cs.sched.Monitor.new(Null; Null).handle($url)
	WEB SEND TEXT($r.body; $r.contentType)
End if
```

Routes under `basePath` (default `/scheduler`):

| Route | Response |
|---|---|
| `/` | The dashboard page (`Resources/monitor/index.html`) |
| `/api/status` | `snapshot()` as JSON |
| `/api/runs/<dag>` | `{dag; runs: […]}` |
| `/api/trigger/<dag>` | `{ok; runId}` |
| `/api/cancel/<runId>` | `{ok}` |

The dashboard polls `/api/status` every 3 seconds: metric cards, scheduled entries with next-run countdown and a trigger button, live runs with a per-task Gantt and cancel button, per-DAG statistics and run history.

## Example

```4d
var $monitor := cs.sched.Monitor.new($scheduler; Null)

// data API
var $live := $monitor.liveRuns()
var $stats := $monitor.stats("etl"; 20)  // {successRate: 92; failureStreak: 0; ...}

// manual operations
var $run := $monitor.trigger("etl"; {env: "prod"})
$monitor.cancelRun($run.runId)
```
