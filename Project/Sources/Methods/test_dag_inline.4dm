//%attributes = {}
// Tests for cs.DagRun semantics in inline mode (deterministic, single process):
// XCom data passing, context shape, params merge, retries, trigger rules, cascades.
// The decision logic exercised here (_evaluatePending/_evaluateRule) is the same
// code path used by the parallel executor.

// fresh counters for the fail-until helpers
Use (Storage)
	Storage.__dagtest__ := New shared object
End use

// history files go to a throwaway folder, not Logs/
var $hist : 4D.Folder := Folder(Temporary folder; fk platform path).folder("dag_inline_"+String(Milliseconds))

// ─────────────────────────────────────────────────────────────────────────────
// 1.  XCom: a task's return value reaches its downstream task
// ─────────────────────────────────────────────────────────────────────────────

var $dag : cs.Dag := cs.Dag.new("xcom")
$dag.historyFolder := $hist
$dag.addTask("a"; Formula({n: 1}); Null)
$dag.addTask("b"; Formula($1.upstream.a.result.n+1); Null).after("a")
var $run : cs.DagRun := $dag.run(Null; {mode: "inline"})
ASSERT($run # Null; "xcom: run starts")
ASSERT($run.state() = "success"; "xcom: run succeeds")
ASSERT(Num($run.result("b")) = 2; "xcom: b received a's result and returned 2")

// ─────────────────────────────────────────────────────────────────────────────
// 2.  Context shape + params merge precedence (dag < task < run-time)
// ─────────────────────────────────────────────────────────────────────────────

var $box : Collection := []
var $dag2 : cs.Dag := cs.Dag.new("ctx")
$dag2.historyFolder := $hist
$dag2.params := {a: 1; b: 1; c: 1}
$dag2.addTask("up"; Formula(True); Null)
$dag2.addTask("probe"; Formula($box.push($1)); {dependsOn: "up"; params: {b: 2; c: 2}})
var $run2 : cs.DagRun := $dag2.run({c: 3}; {mode: "inline"})
ASSERT($run2.state() = "success"; "ctx: run succeeds")
ASSERT($box.length = 1; "ctx: probe captured the context")

var $ctx : Object := $box[0]
ASSERT($ctx.run.dagName = "ctx"; "ctx: run.dagName")
ASSERT(String($ctx.run.id) # ""; "ctx: run.id present")
ASSERT($ctx.run.trigger = "manual"; "ctx: default trigger")
ASSERT(Num($ctx.run.attempt) = 1; "ctx: attempt number")
ASSERT($ctx.task.name = "probe"; "ctx: task.name")
ASSERT(Num($ctx.params.a) = 1; "params merge: dag value kept")
ASSERT(Num($ctx.params.b) = 2; "params merge: task overrides dag")
ASSERT(Num($ctx.params.c) = 3; "params merge: run-time overrides task")
ASSERT($ctx.upstream.up.state = "success"; "ctx: upstream state visible")

// ─────────────────────────────────────────────────────────────────────────────
// 3.  Retries: fail twice with retries 2 -> success on attempt 3
// ─────────────────────────────────────────────────────────────────────────────

var $dag3 : cs.Dag := cs.Dag.new("retryok")
$dag3.historyFolder := $hist
$dag3.addTask("flaky"; "_TEST_DAG_TASK"; {retries: 2; params: {failKey: "in_ok"; failUntil: 3}})
var $run3 : cs.DagRun := $dag3.run(Null; {mode: "inline"})
ASSERT($run3.state() = "success"; "retry: succeeds after retries")
var $info3 : Object := $run3.info()
ASSERT(Num($info3.tasks.flaky.attempts) = 3; "retry: 3 attempts recorded")
ASSERT(Num($run3.result("flaky").attempt) = 3; "retry: result comes from attempt 3")

// exhausted retries -> failed, downstream allSuccess -> upstreamFailed
var $dag4 : cs.Dag := cs.Dag.new("retryko")
$dag4.historyFolder := $hist
$dag4.addTask("doomed"; "_TEST_DAG_TASK"; {retries: 1; params: {failKey: "in_ko"; failUntil: 99}})
$dag4.addTask("child"; Formula(True); {dependsOn: "doomed"})
var $run4 : cs.DagRun := $dag4.run(Null; {mode: "inline"})
ASSERT($run4.state() = "failed"; "retry: run fails when retries exhausted")
var $info4 : Object := $run4.info()
ASSERT(Num($info4.tasks.doomed.attempts) = 2; "retry: retries 1 = 2 attempts")
ASSERT($info4.tasks.doomed.state = "failed"; "retry: task terminal state failed")
ASSERT(Position("intentional"; String($info4.tasks.doomed.error)) > 0; "retry: last error kept")
ASSERT($info4.tasks.child.state = "upstreamFailed"; "retry: downstream marked upstreamFailed")

// ─────────────────────────────────────────────────────────────────────────────
// 4.  Trigger rules against one failed + one succeeded upstream
// ─────────────────────────────────────────────────────────────────────────────

var $dag5 : cs.Dag := cs.Dag.new("rules")
$dag5.historyFolder := $hist
$dag5.addTask("ok"; Formula(True); Null)
$dag5.addTask("bad"; "_TEST_DAG_TASK"; {params: {failKey: "in_rules"; failUntil: 99}})
$dag5.addTask("all_s"; Formula(True); {dependsOn: ["ok"; "bad"]})
$dag5.addTask("all_d"; Formula(True); {dependsOn: ["ok"; "bad"]; triggerRule: "allDone"})
$dag5.addTask("one_f"; Formula(True); {dependsOn: ["ok"; "bad"]; triggerRule: "oneFailed"})
$dag5.addTask("one_s"; Formula(True); {dependsOn: ["ok"; "bad"]; triggerRule: "oneSuccess"})
$dag5.addTask("none_f"; Formula(True); {dependsOn: ["bad"]; triggerRule: "noneFailed"})
var $run5 : cs.DagRun := $dag5.run(Null; {mode: "inline"})
ASSERT($run5.state() = "failed"; "rules: run failed because bad failed")
var $info5 : Object := $run5.info()
ASSERT($info5.tasks.all_s.state = "upstreamFailed"; "allSuccess -> upstreamFailed")
ASSERT($info5.tasks.all_d.state = "success"; "allDone -> ran")
ASSERT($info5.tasks.one_f.state = "success"; "oneFailed -> ran")
ASSERT($info5.tasks.one_s.state = "success"; "oneSuccess -> ran")
ASSERT($info5.tasks.none_f.state = "upstreamFailed"; "noneFailed -> upstreamFailed")

// ─────────────────────────────────────────────────────────────────────────────
// 5.  Skip paths: oneFailed with no failure, noneFailed accepts skipped upstream
// ─────────────────────────────────────────────────────────────────────────────

var $dag6 : cs.Dag := cs.Dag.new("skips")
$dag6.historyFolder := $hist
$dag6.addTask("fine"; Formula(True); Null)
$dag6.addTask("of_skip"; Formula(True); {dependsOn: "fine"; triggerRule: "oneFailed"})
$dag6.addTask("nf_after_skip"; Formula(True); {dependsOn: "of_skip"; triggerRule: "noneFailed"})
$dag6.addTask("os_after_skip"; Formula(True); {dependsOn: "of_skip"; triggerRule: "oneSuccess"})
var $run6 : cs.DagRun := $dag6.run(Null; {mode: "inline"})
ASSERT($run6.state() = "success"; "skips: rule-based skips do not fail the run")
var $info6 : Object := $run6.info()
ASSERT($info6.tasks.of_skip.state = "skipped"; "oneFailed with no failure -> skipped")
ASSERT($info6.tasks.nf_after_skip.state = "success"; "noneFailed tolerates skipped upstream")
ASSERT($info6.tasks.os_after_skip.state = "skipped"; "oneSuccess with no success -> skipped")

// ─────────────────────────────────────────────────────────────────────────────
// 6.  Failure cascades two levels through allSuccess
// ─────────────────────────────────────────────────────────────────────────────

var $dag7 : cs.Dag := cs.Dag.new("cascade")
$dag7.historyFolder := $hist
$dag7.addTask("boom"; "_TEST_DAG_TASK"; {params: {failKey: "in_casc"; failUntil: 99}})
$dag7.addTask("mid"; Formula(True); {dependsOn: "boom"})
$dag7.addTask("leaf"; Formula(True); {dependsOn: "mid"})
var $run7 : cs.DagRun := $dag7.run(Null; {mode: "inline"})
ASSERT($run7.state() = "failed"; "cascade: run failed")
var $info7 : Object := $run7.info()
ASSERT($info7.tasks.mid.state = "upstreamFailed"; "cascade: level 1")
ASSERT($info7.tasks.leaf.state = "upstreamFailed"; "cascade: level 2")

// ALERT("Dag inline tests passed!")
