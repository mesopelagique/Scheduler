//%attributes = {}
// Examples / tests for cs.Scheduler

// ─────────────────────────────────────────────────────────────────────────────
// 1.  Launch from schedule.json (background New process)
// ─────────────────────────────────────────────────────────────────────────────
// Tasks listed in Resources/schedule.json run automatically.
// The loop process re-reads the file only when its size or modification date changes.

var $file : 4D.File := Folder(fk resources folder).file("schedule.json")
var $sched : cs.Scheduler := cs.Scheduler.new($file)
$sched.checkInterval := 60  // wake at most every 60 s (also how fast file changes are picked up)
$sched.start()              // spawns "_SCHEDULER_LOOP" as a New process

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

var $fired : Boolean := False
var $sched4 : cs.Scheduler := cs.Scheduler.new(Null)
$sched4.addTask("past"; cs.Schedule.new("* * * * *"); Formula($fired := True); False)

// Force the expected next-run to be in the past
$sched4._extraTasks[0]._nextDate := Current date
$sched4._extraTasks[0]._nextTime := Num(Current time) - 10  // 10 seconds ago

$sched4.tick()
ASSERT($fired; "missed-window: task with past _nextTime must fire on next tick")

// ALERT("Scheduler tests passed!")
