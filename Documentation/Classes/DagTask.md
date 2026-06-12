# DagTask

One node of a cs.sched.Dag: an action (method name or Formula) plus its dependencies and run options (retries, trigger rule, timeout, params).

## Description

Usually created through `cs.sched.Dag.addTask()`, which returns the task so options can be chained fluently.

### Constructor

```4d
cs.sched.DagTask.new($name : Text; $action : Variant; $options : Object) : cs.sched.DagTask
```

`$action`: a method name (`Text`) or a `Formula` object. The action receives the run context as its single parameter (`$1` for formulas, the parameter of `EXECUTE METHOD` for methods) and its return value becomes the task's result, visible to downstream tasks.

`$options` (all optional): `{dependsOn: Text | Collection; retries: Integer; retryDelay: Integer; triggerRule: Text; timeoutSeconds: Integer; params: Object}`.

### Properties

| Property | Type | Default | Description |
|---|---|---|---|
| `name` | Text | — | Unique task name within the DAG |
| `method` | Text | `""` | Method-name action (`""` when a formula is used) |
| `formula` | Object | `Null` | Formula action (code-authored DAGs only) |
| `dependsOn` | Collection | `[]` | Upstream task names |
| `retries` | Integer | `0` | Extra attempts after a failure (`2` = up to 3 attempts) |
| `retryDelay` | Integer | `0` | Seconds between attempts (sleeps in the task's own worker, never blocks the orchestrator) |
| `triggerRule` | Text | `"allSuccess"` | See trigger rules below |
| `timeoutSeconds` | Integer | `0` | Per-attempt budget, `0` = none. A timed-out attempt is aborted and fails with `"timeout after Ns"` |
| `params` | Object | `{}` | Task params, merged over dag params and under run-time params |

### Trigger rules

| Rule | Runs when | Skipped/propagated when |
|---|---|---|
| `allSuccess` | every upstream succeeded | any upstream failed or skipped → `upstreamFailed` |
| `allDone` | every upstream finished (any outcome) | never |
| `oneSuccess` | as soon as one upstream succeeds | all done, none succeeded → `skipped` |
| `oneFailed` | as soon as one upstream fails | all done, none failed → `skipped` |
| `noneFailed` | all done and none failed (skips OK) | any upstream failed → `upstreamFailed` |

### Fluent functions (all return This)

| Function | Description |
|---|---|
| `after($names : Variant)` | Declare upstream dependencies (`Text` or `Collection`) |
| `retry($count ; $delaySeconds)` | Allow `$count` extra attempts, `$delaySeconds` apart |
| `rule($triggerRule)` | Set the trigger rule |
| `with($params)` | Set task-level params |

## Example

```4d
var $dag : cs.sched.Dag := cs.sched.Dag.new("sync")
$dag.addTask("fetch"; "SYNC_FETCH"; {retries: 3; retryDelay: 60; timeoutSeconds: 300})
$dag.addTask("apply"; "SYNC_APPLY").after("fetch")
$dag.addTask("report"; "SYNC_REPORT").after(["fetch"; "apply"]).rule("allDone").with({channel: "ops"})
```
