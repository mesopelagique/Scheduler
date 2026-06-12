//%attributes = {}
// Tests for DAGs driven by schedule.json: loading (inline "dag" and "dagFile"),
// tick() firing, overlap skip, invalid-DAG resilience, hot-reload preservation.

Use (Storage)
	Storage.__dagtest__ := New shared object
End use

// ─────────────────────────────────────────────────────────────────────────────
// 1.  Build a temp schedule.json with an inline dag, a dagFile dag, a cyclic dag
// ─────────────────────────────────────────────────────────────────────────────

var $tmp : 4D.Folder := Folder(Temporary folder; fk platform path).folder("dag_json_"+String(Milliseconds))
$tmp.folder("dags").create()

$tmp.folder("dags").file("sync.json").setText(JSON Stringify(\
	{name: "sync"; tasks: [{name: "step"; method: "_TEST_DAG_TASK"}]}))

var $config : Object := {dags: [\
	{name: "etl"; enabled: True; schedule: "0 2 * * *"; \
	dag: {tasks: [{name: "one"; method: "_TEST_DAG_TASK"; params: {sleepMs: 800}}]}}; \
	{name: "sync"; enabled: True; schedule: "0 6 * * *"; dagFile: "dags/sync.json"}; \
	{name: "cyclic"; enabled: True; schedule: "0 1 * * *"; \
	dag: {tasks: [{name: "n1"; method: "M"; dependsOn: ["n2"]}; {name: "n2"; method: "M"; dependsOn: ["n1"]}]}}; \
	{name: "off"; enabled: False; schedule: "0 1 * * *"; \
	dag: {tasks: [{name: "x"; method: "M"}]}}\
	]}
var $file : 4D.File := $tmp.file("schedule.json")
$file.setText(JSON Stringify($config))

var $sched : cs.Scheduler := cs.Scheduler.new($file)
ASSERT($sched._tasks.length = 2; "load: cyclic and disabled dags skipped, 2 kept")
ASSERT($sched._tasks[0].dag # Null; "load: inline dag parsed")
ASSERT($sched._tasks[1].dag.task("step") # Null; "load: dagFile resolved relative to schedule.json")

// ─────────────────────────────────────────────────────────────────────────────
// 2.  tick() fires an overdue dag (non-blocking) and skips overlapping runs
// ─────────────────────────────────────────────────────────────────────────────

$sched._tasks[0]._nextDate := Current date
$sched._tasks[0]._nextTime := Num(Current time)-10
$sched.tick()
var $run : cs.DagRun := $sched._tasks[0].lastRun
ASSERT($run # Null; "tick: overdue dag fired")

// second overdue occurrence while the 800 ms task is still running -> skipped
$sched._tasks[0]._nextDate := Current date
$sched._tasks[0]._nextTime := Num(Current time)-10
$sched.tick()
ASSERT($sched._tasks[0].lastRun = $run; "tick: overlapping occurrence skipped")

ASSERT($run.wait(15); "tick: dag run finishes")
ASSERT($run.state() = "success"; "tick: dag run succeeded")

// after the run finished, a new occurrence fires a new run
$sched._tasks[0]._nextDate := Current date
$sched._tasks[0]._nextTime := Num(Current time)-10
$sched.tick()
ASSERT($sched._tasks[0].lastRun # $run; "tick: new run once previous finished")
ASSERT($sched._tasks[0].lastRun.wait(15); "tick: second run finishes")

// ─────────────────────────────────────────────────────────────────────────────
// 3.  Hot reload preserves next-run times and lastRun of existing dags
// ─────────────────────────────────────────────────────────────────────────────

var $keepDate : Date := $sched._tasks[1]._nextDate
var $keepTime : Integer := $sched._tasks[1]._nextTime
var $keepRun : Object := $sched._tasks[0].lastRun

$config.dags.push({name: "extra"; enabled: True; schedule: "0 4 * * *"; \
	dag: {tasks: [{name: "x"; method: "_TEST_DAG_TASK"}]}})
$file.setText(JSON Stringify($config; *))  // size change forces a reload on next tick

$sched.tick()
ASSERT($sched._tasks.length = 3; "reload: new dag picked up")
ASSERT($sched._tasks[1]._nextDate = $keepDate; "reload: next-run date preserved")
ASSERT($sched._tasks[1]._nextTime = $keepTime; "reload: next-run time preserved")
ASSERT($sched._tasks[0].lastRun = $keepRun; "reload: lastRun preserved for overlap detection")

// ALERT("Dag JSON tests passed!")
