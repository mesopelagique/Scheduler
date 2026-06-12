//%attributes = {}
// Examples / tests for cs.Scheduler

// ─────────────────────────────────────────────────────────────────────────────
// 0.  Build a temporary schedule.json (removed at the end of this test)
// ─────────────────────────────────────────────────────────────────────────────

var $tmp : 4D.Folder := Folder(Temporary folder; fk platform path).folder("scheduler_test_"+String(Milliseconds))
$tmp.create()
var $file : 4D.File := $tmp.file("schedule.json")
$file.setText(JSON Stringify({tasks: [\
	{name: "DailySync"; enabled: True; persistent: True; method: "MY_4D_METHOD"; \
	schedule: {frequency: "Daily"; daily: {hour: "08:00:00"}}}; \
	{name: "HourlyReport"; enabled: True; method: "MY_HOURLY"; schedule: "0 * * * *"}; \
	{name: "Disabled"; enabled: False; method: "MY_OFF"; schedule: "0 * * * *"}\
	]}))

// ─────────────────────────────────────────────────────────────────────────────
// 1.  Launch from schedule.json (background New process)
// ─────────────────────────────────────────────────────────────────────────────
// The loop process re-reads the file only when its size or modification date changes.

var $sched : cs.Scheduler := cs.Scheduler.new($file)
ASSERT($sched._tasks.length = 2; "file: 2 enabled tasks loaded, disabled one skipped")
ASSERT($sched._tasks[0].name = "DailySync"; "file: task name parsed")
ASSERT($sched._tasks[0].persistent; "file: persistent flag parsed")
ASSERT($sched._tasks[1].schedule.frequency = "Cron"; "file: cron schedule parsed")

$sched.checkInterval := 60  // wake at most every 60 s (also how fast file changes are picked up)
$sched.start()              // spawns "_SCHEDULER_LOOP" as a New process
ASSERT(Process number("Scheduler") > 0; "start: background loop process exists")

// ─────────────────────────────────────────────────────────────────────────────
// 2.  Programmatic task with a Formula (runs in the current process)
// ─────────────────────────────────────────────────────────────────────────────
// Use addTask() when you want a Formula instead of a method name.
// runLoop() blocks, so put this in its own New process.

var $sched2 : cs.Scheduler := cs.Scheduler.new(Null)

// Every minute — Formula, non-persistent (runs in-process)
$sched2.addTask("Heartbeat"; cs.Schedule.new("* * * * *"); Formula(ALERT("tick")); False)

// Daily at 08:00 — method name, persistent worker
$sched2.addTask("DailyReport"; cs.Schedule.new({frequency: "Daily"; daily: {hour: "08:00:00"}}); \
	"DAILY_REPORT_METHOD"; True)

// Blocks the current process — typically call this inside a New process:
// New process("MY_SCHEDULER_STARTER"; 0; "MyScheduler")
// $sched2.runLoop()

// ─────────────────────────────────────────────────────────────────────────────
// 3.  Verify tick() returns sensible delay
// ─────────────────────────────────────────────────────────────────────────────

var $sched3 : cs.Scheduler := cs.Scheduler.new(Null)
$sched3.addTask("soon"; cs.Schedule.new("* * * * *"); Formula(Null); False)
var $delay : Integer := $sched3.tick()
ASSERT($delay > 0; "tick: delay must be positive")
ASSERT($delay <= 60; "tick: delay must be within 60 s for every-minute task")

// ─────────────────────────────────────────────────────────────────────────────
// 4.  Missed-window test: if _nextTime is already past, task must fire on tick
// ─────────────────────────────────────────────────────────────────────────────
// Formulas capture local scalars BY COPY (assigning to a captured Boolean would
// only change the copy) — but captured object/collection references are shared,
// so the task proves it ran by pushing into a captured collection.

var $box : Collection := []
var $sched4 : cs.Scheduler := cs.Scheduler.new(Null)
$sched4.addTask("past"; cs.Schedule.new("* * * * *"); Formula($box.push("fired")); False)

// Force the expected next-run to be in the past
$sched4._extraTasks[0]._nextDate := Current date
$sched4._extraTasks[0]._nextTime := Num(Current time)-10  // 10 seconds ago

$sched4.tick()
ASSERT($box.length = 1; "missed-window: task with past _nextTime must fire on next tick")

// ─────────────────────────────────────────────────────────────────────────────
// 5.  Cleanup: stop the background loop, remove the temporary file
// ─────────────────────────────────────────────────────────────────────────────

var $loopPid : Integer := Process number("Scheduler")
If ($loopPid > 0)
	ABORT PROCESS BY ID($loopPid)
End if

$file.delete()
ASSERT(Not($file.exists); "cleanup: temporary schedule.json removed")
$tmp.delete(Delete with contents)

// ALERT("Scheduler tests passed!")
