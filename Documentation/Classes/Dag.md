# Dag

A named directed acyclic graph of tasks (Airflow-like orchestration): tasks linked by dependencies, run in parallel workers with retries, trigger rules, data passing and a JSON run history.

## Description

A `Dag` is built either **fluently from code** (supports Formula objects) or **declaratively** from an object/JSON definition (method names only). Calling `run()` validates the graph and starts a `cs.sched.DagRun`.

### Constructor

```4d
cs.sched.Dag.new($config : Variant) : cs.sched.Dag
```

| `$config` | Result |
|---|---|
| `Text` | Empty DAG with that name — build it with `addTask()` |
| `Object` | Declarative definition (same shape as the JSON form below) |

### Declarative / JSON shape

```json
{
  "name": "etl",
  "maxParallel": 4,
  "allowConcurrentRuns": false,
  "params": { "env": "prod" },
  "tasks": [
    { "name": "extract", "method": "MY_EXTRACT", "retries": 2, "retryDelay": 30 },
    { "name": "load", "method": "MY_LOAD", "dependsOn": ["extract"], "timeoutSeconds": 600 },
    { "name": "alert", "method": "MY_ALERT", "dependsOn": ["load"], "triggerRule": "oneFailed" }
  ]
}
```

### Properties

| Property | Type | Default | Description |
|---|---|---|---|
| `name` | Text | — | DAG name (used for worker names, history folder, run ids) |
| `tasks` | Collection | `[]` | The `cs.sched.DagTask` nodes |
| `params` | Object | `{}` | Default run params (JSON-safe), merged under task and run-time params |
| `maxParallel` | Integer | `0` | Max tasks running at once, `0` = unlimited |
| `allowConcurrentRuns` | Boolean | `False` | When scheduled: skip an occurrence while the previous run is still going |
| `historyFolder` | 4D.Folder | `Null` | Run-history destination (default `Logs/dag_runs/<name>/`) |
| `lastValidation` | Object | `Null` | Result of the last `validate()` call |

### Functions

#### addTask( name ; action ; options ) : cs.sched.DagTask

Adds a task. `action` is a method name (`Text`) or a `Formula` object. `options` (all optional): `{dependsOn; retries; retryDelay; triggerRule; timeoutSeconds; params}`. Returns the `cs.sched.DagTask` so the fluent helpers `.after()`, `.retry()`, `.rule()`, `.with()` can be chained.

#### task( name ) : cs.sched.DagTask

Finds a task by name, `Null` when absent.

#### validate() : Object

Returns `{success: Boolean; errors: Collection of Text}` and caches it in `lastValidation`. Rejects: empty name/dag, duplicate task names, unknown or self dependencies, missing action, unknown trigger rule, negative numbers, and **cycles** (Kahn's algorithm — the error names the tasks involved).

#### run( params ; options ) : cs.sched.DagRun

Validates, then starts a run. Returns `Null` when the definition is invalid (errors in `lastValidation`).

- `params`: run-time params, merged over dag and task params.
- `options.mode`: `"parallel"` (default, returns immediately, one worker per task) or `"inline"` (sequential in the current process, blocks until done — deterministic, required for formulas bound to the current process).
- `options.trigger`: `"manual"` (default) or `"schedule"`.

#### toObject() : Object

JSON-safe definition (same shape as the constructor object form). Returns `Null` when a task uses a Formula.

## Example

```4d
var $dag : cs.sched.Dag := cs.sched.Dag.new("etl")
$dag.addTask("extract_a"; "ETL_EXTRACT_A"; {retries: 2; retryDelay: 30})
$dag.addTask("extract_b"; "ETL_EXTRACT_B")
$dag.addTask("transform"; "ETL_TRANSFORM").after(["extract_a"; "extract_b"])
$dag.addTask("load"; "ETL_LOAD").after("transform")
$dag.addTask("alert"; "ETL_ALERT").after(["transform"; "load"]).rule("oneFailed")

var $run : cs.sched.DagRun := $dag.run({env: "prod"}; Null)  // non-blocking
If ($run # Null)
	$run.wait(600)
	If ($run.state() = "success")
		// $run.result("load") -> load's return value
	End if
Else
	// $dag.lastValidation.errors
End if
```
