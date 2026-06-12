//%attributes = {}
// Tests for cs.Monitor: live-run registry, history reading, stats, snapshot,
// trigger/cancel by name, and the HTTP routing of handle().

Use (Storage)
	Storage.__dagtest__ := New shared object
End use

var $root : 4D.Folder := Folder(Temporary folder; fk platform path).folder("monitor_test_"+String(Milliseconds))
$root.create()
var $monitor : cs.Monitor := cs.Monitor.new(Null; $root)

// ─────────────────────────────────────────────────────────────────────────────
// 1.  Live registry: a parallel run is visible while in flight, gone after
// ─────────────────────────────────────────────────────────────────────────────

var $dag : cs.Dag := cs.Dag.new("live")
$dag.historyFolder := $root.folder("live")
$dag.addTask("slow"; "_TEST_DAG_TASK"; {params: {sleepMs: 1200}})
var $run : cs.DagRun := $dag.run(Null; Null)

var $live : Collection := $monitor.liveRuns()
var $mine : Collection := $live.query("runId = :1"; $run.runId)
ASSERT($mine.length = 1; "live: in-flight run visible in registry")
ASSERT($mine[0].dag = "live"; "live: dag name in registry entry")
ASSERT($mine[0].state = "running"; "live: state mirrored")

ASSERT($run.wait(15); "live: run finishes")
$live := $monitor.liveRuns()
ASSERT($live.query("runId = :1"; $run.runId).length = 0; "live: finished run removed from registry")
ASSERT($run.state() = "success"; "live: mirror still readable after removal")

// ─────────────────────────────────────────────────────────────────────────────
// 2.  History reading + stats (one success, one failed dag)
// ─────────────────────────────────────────────────────────────────────────────

var $okDag : cs.Dag := cs.Dag.new("h_ok")
$okDag.historyFolder := $root.folder("h_ok")
$okDag.addTask("one"; "_TEST_DAG_TASK"; Null)
var $r1 : cs.DagRun := $okDag.run(Null; {mode: "inline"})
var $r2 : cs.DagRun := $okDag.run(Null; {mode: "inline"})

var $koDag : cs.Dag := cs.Dag.new("h_ko")
$koDag.historyFolder := $root.folder("h_ko")
$koDag.addTask("boom"; "_TEST_DAG_TASK"; {params: {failKey: "mon_ko"; failUntil: 99}})
var $r3 : cs.DagRun := $koDag.run(Null; {mode: "inline"})

var $runs : Collection := $monitor.runs("h_ok"; 10)
ASSERT($runs.length = 2; "history: both runs recorded")
ASSERT($runs[0].runId = $r2.runId; "history: newest first")
ASSERT($monitor.lastRun("h_ok").state = "success"; "history: lastRun state")
ASSERT($monitor.lastRun("nope") = Null; "history: Null for unknown dag")

var $stats : Object := $monitor.stats("h_ok"; 10)
ASSERT($stats.total = 2; "stats: total")
ASSERT($stats.successRate = 100; "stats: success rate")
ASSERT($stats.failureStreak = 0; "stats: no failure streak")
ASSERT($stats.avgDurationMs >= 0; "stats: avg duration present")

$stats := $monitor.stats("h_ko"; 10)
ASSERT($stats.failed = 1; "stats: failed counted")
ASSERT($stats.lastState = "failed"; "stats: last state failed")
ASSERT($stats.failureStreak = 1; "stats: failure streak")

var $names : Collection := $monitor.dagNames()
ASSERT($names.indexOf("h_ok") >= 0; "dagNames: from history")
ASSERT($names.indexOf("h_ko") >= 0; "dagNames: from history (failed dag)")

// ─────────────────────────────────────────────────────────────────────────────
// 3.  Snapshot with a scheduler + trigger by name
// ─────────────────────────────────────────────────────────────────────────────

var $sched : cs.Scheduler := cs.Scheduler.new(Null)
var $tDag : cs.Dag := cs.Dag.new("trig")
$tDag.historyFolder := $root.folder("trig")
$tDag.addTask("step"; "_TEST_DAG_TASK"; Null)
$sched.addDag($tDag; cs.Schedule.new("0 2 * * *"); {env: "test"})

var $schedMonitor : cs.Monitor := cs.Monitor.new($sched; $root)
var $snap : Object := $schedMonitor.snapshot()
ASSERT(String($snap.now) # ""; "snapshot: timestamp")
ASSERT($snap.scheduled.length = 1; "snapshot: scheduled entry")
ASSERT($snap.scheduled[0].kind = "dag"; "snapshot: kind dag")
ASSERT($snap.scheduled[0].schedule = "cron 0 2 * * *"; "snapshot: schedule text")
ASSERT($snap.scheduled[0].secondsToNext > 0; "snapshot: next run in the future")
ASSERT($snap.dags.query("name = :1"; "h_ok").length = 1; "snapshot: dag summaries present")

var $trun : cs.DagRun := $schedMonitor.trigger("trig"; Null)
ASSERT($trun # Null; "trigger: known dag starts")
ASSERT($trun.trigger = "manual"; "trigger: manual trigger recorded")
ASSERT($trun.wait(15); "trigger: run finishes")
ASSERT($trun.state() = "success"; "trigger: run succeeded")
ASSERT($schedMonitor.trigger("ghost"; Null) = Null; "trigger: unknown dag returns Null")

// ─────────────────────────────────────────────────────────────────────────────
// 4.  cancelRun by id (no DagRun object needed)
// ─────────────────────────────────────────────────────────────────────────────

var $cDag : cs.Dag := cs.Dag.new("cancelmon")
$cDag.historyFolder := $root.folder("cancelmon")
$cDag.addTask("slow"; "_TEST_DAG_TASK"; {params: {sleepMs: 10000}})
var $cRun : cs.DagRun := $cDag.run(Null; Null)
DELAY PROCESS(Current process; 20)  // let it start
ASSERT($monitor.cancelRun($cRun.runId); "cancelRun: known run accepted")
ASSERT($cRun.wait(10); "cancelRun: run ends")
ASSERT($cRun.state() = "canceled"; "cancelRun: state canceled")
ASSERT(Not($monitor.cancelRun("ghost_run")); "cancelRun: unknown id rejected")

// ─────────────────────────────────────────────────────────────────────────────
// 5.  handle(): routing, JSON payloads, dashboard page, 404
// ─────────────────────────────────────────────────────────────────────────────

var $resp : Object := $schedMonitor.handle("/scheduler/api/status")
ASSERT($resp.status = 200; "handle: status 200")
ASSERT(Position("json"; $resp.contentType) > 0; "handle: json content type")
var $body : Object := JSON Parse($resp.body)
ASSERT($body.scheduled.length = 1; "handle: status payload parses")

$resp := $schedMonitor.handle("/scheduler/api/runs/h_ok?x=1")
$body := JSON Parse($resp.body)
ASSERT($body.dag = "h_ok"; "handle: runs route extracts dag name (query stripped)")
ASSERT($body.runs.length = 2; "handle: runs returned")

$resp := $schedMonitor.handle("/scheduler/api/trigger/trig")
$body := JSON Parse($resp.body)
ASSERT(Bool($body.ok); "handle: trigger route ok")
ASSERT(String($body.runId) # ""; "handle: trigger returns runId")
ASSERT($schedMonitor.cancelRun(String($body.runId)) | True; "handle: cleanup triggered run")

$resp := $schedMonitor.handle("/scheduler")
ASSERT($resp.status = 200; "handle: dashboard page served")
ASSERT(Position("html"; $resp.contentType) > 0; "handle: html content type")
ASSERT(Position("Scheduler monitor"; $resp.body) > 0; "handle: dashboard content")

$resp := $schedMonitor.handle("/scheduler/api/nope")
ASSERT($resp.status = 404; "handle: unknown route is 404")

// give the triggered run time to finish before the test ends
DELAY PROCESS(Current process; 60)

// ALERT("Monitor tests passed!")
