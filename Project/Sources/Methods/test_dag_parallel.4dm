//%attributes = {}
// Tests for cs.DagRun in parallel mode: real workers, overlap evidence,
// non-blocking retries, per-attempt timeout, cancel, history file.

// fresh counters for the fail-until helpers
Use (Storage)
	Storage.__dagtest__ := New shared object
End use

var $hist : 4D.Folder := Folder(Temporary folder; fk platform path).folder("dag_parallel_"+String(Milliseconds))

// ─────────────────────────────────────────────────────────────────────────────
// 1.  run() returns immediately; independent 1 s tasks overlap
// ─────────────────────────────────────────────────────────────────────────────

var $dag : cs.Dag := cs.Dag.new("par")
$dag.historyFolder := $hist
$dag.addTask("a"; "_TEST_DAG_TASK"; {params: {sleepMs: 1000}})
$dag.addTask("b"; "_TEST_DAG_TASK"; {params: {sleepMs: 1000}})
$dag.addTask("join"; "_TEST_DAG_TASK"; {dependsOn: ["a"; "b"]})

var $t0 : Integer := Milliseconds
var $run : cs.DagRun := $dag.run(Null; Null)
ASSERT($run # Null; "par: run starts")
ASSERT((Milliseconds-$t0) < 500; "par: run() must return immediately, not block")
ASSERT($run.wait(30); "par: run finishes within 30 s")
var $total : Integer := Milliseconds-$t0
ASSERT($run.state() = "success"; "par: run succeeds")
ASSERT($total < 1800; "par: two independent 1 s tasks must overlap (total "+String($total)+" ms)")

var $ra : Object := $run.result("a")
var $rb : Object := $run.result("b")
ASSERT(($ra.start < $rb.end) & ($rb.start < $ra.end); "par: intervals of a and b overlap")
var $rj : Object := $run.result("join")
ASSERT(($rj.start >= $ra.end) & ($rj.start >= $rb.end); "par: join starts after both upstreams")

// history file: exists, parses, carries per-task detail
var $hfile : 4D.File := $hist.file($run.runId+".json")
ASSERT($hfile.exists; "history: file written")
var $doc : Object := JSON Parse($hfile.getText("UTF-8"))
ASSERT($doc.state = "success"; "history: final state")
ASSERT($doc.tasks.length = 3; "history: every task logged")
ASSERT(Num($doc.tasks[0].attempts) = 1; "history: attempts logged")
ASSERT(Num($doc.durationMs) > 0; "history: run duration logged")

// ─────────────────────────────────────────────────────────────────────────────
// 2.  Formula task with XCom in a worker (captured formula path)
// ─────────────────────────────────────────────────────────────────────────────

var $dagX : cs.Dag := cs.Dag.new("parxcom")
$dagX.historyFolder := $hist
$dagX.addTask("a"; Formula({n: 41}); Null)
$dagX.addTask("b"; Formula($1.upstream.a.result.n+1); Null).after("a")
var $runX : cs.DagRun := $dagX.run(Null; Null)
ASSERT($runX.wait(10); "parxcom: finishes")
ASSERT($runX.state() = "success"; "parxcom: succeeds")
ASSERT(Num($runX.result("b")) = 42; "parxcom: xcom works across workers")

// ─────────────────────────────────────────────────────────────────────────────
// 3.  retryDelay never blocks the orchestrator
// ─────────────────────────────────────────────────────────────────────────────

var $dag2 : cs.Dag := cs.Dag.new("retrypar")
$dag2.historyFolder := $hist
$dag2.addTask("x"; "_TEST_DAG_TASK"; {retries: 1; retryDelay: 2; params: {failKey: "p_retry"; failUntil: 2}})
$dag2.addTask("y"; "_TEST_DAG_TASK"; {params: {sleepMs: 100}})
var $run2 : cs.DagRun := $dag2.run(Null; Null)
ASSERT($run2.wait(30); "retrypar: finishes")
ASSERT($run2.state() = "success"; "retrypar: succeeds after one retry")
var $info2 : Object := $run2.info()
ASSERT(Num($info2.tasks.x.attempts) = 2; "retrypar: 2 attempts")
var $rx : Object := $run2.result("x")
var $ry : Object := $run2.result("y")
ASSERT($ry.end < $rx.start; "retrypar: y finished while x was waiting to retry")

// ─────────────────────────────────────────────────────────────────────────────
// 4.  Per-attempt timeout aborts a stuck task and the run terminates
// ─────────────────────────────────────────────────────────────────────────────

var $dag3 : cs.Dag := cs.Dag.new("tmo")
$dag3.historyFolder := $hist
$dag3.addTask("slow"; "_TEST_DAG_TASK"; {timeoutSeconds: 1; params: {sleepMs: 10000}})
var $t1 : Integer := Milliseconds
var $run3 : cs.DagRun := $dag3.run(Null; Null)
ASSERT($run3.wait(15); "tmo: run terminates despite the stuck task")
ASSERT($run3.state() = "failed"; "tmo: run failed")
var $info3 : Object := $run3.info()
ASSERT($info3.tasks.slow.state = "failed"; "tmo: task failed")
ASSERT(Position("timeout"; String($info3.tasks.slow.error)) > 0; "tmo: error mentions timeout")
ASSERT((Milliseconds-$t1) < 8000; "tmo: did not wait for the 10 s sleep")

// ─────────────────────────────────────────────────────────────────────────────
// 5.  cancel() aborts running tasks and skips the rest
// ─────────────────────────────────────────────────────────────────────────────

var $dag4 : cs.Dag := cs.Dag.new("cancelpar")
$dag4.historyFolder := $hist
$dag4.addTask("slow"; "_TEST_DAG_TASK"; {params: {sleepMs: 10000}})
$dag4.addTask("after"; "_TEST_DAG_TASK"; {dependsOn: "slow"})
var $run4 : cs.DagRun := $dag4.run(Null; Null)
DELAY PROCESS(Current process; 30)  // let it start (0.5 s)
$run4.cancel()
ASSERT($run4.wait(10); "cancel: run ends after cancel")
ASSERT($run4.state() = "canceled"; "cancel: run state canceled")
var $info4 : Object := $run4.info()
ASSERT($info4.tasks.slow.state = "skipped"; "cancel: running task skipped")
ASSERT($info4.tasks.after.state = "skipped"; "cancel: pending task skipped")

// ─────────────────────────────────────────────────────────────────────────────
// 6.  maxParallel throttles concurrency
// ─────────────────────────────────────────────────────────────────────────────

var $dag5 : cs.Dag := cs.Dag.new("throttle")
$dag5.historyFolder := $hist
$dag5.maxParallel := 1
$dag5.addTask("s1"; "_TEST_DAG_TASK"; {params: {sleepMs: 400}})
$dag5.addTask("s2"; "_TEST_DAG_TASK"; {params: {sleepMs: 400}})
var $run5 : cs.DagRun := $dag5.run(Null; Null)
ASSERT($run5.wait(30); "throttle: finishes")
ASSERT($run5.state() = "success"; "throttle: succeeds")
var $r1 : Object := $run5.result("s1")
var $r2 : Object := $run5.result("s2")
ASSERT(($r1.end <= $r2.start) | ($r2.end <= $r1.start); "throttle: maxParallel 1 serializes tasks")

// ALERT("Dag parallel tests passed!")
