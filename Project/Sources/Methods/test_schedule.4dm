//%attributes = {}
// Unit tests for cs.Scheduler

// Helper: Time value from HH:MM (seconds from midnight)
// We avoid time literals here and use integer seconds directly.

var $now : Integer := Current time
var $today : Date := Current date
var $s : cs.Schedule
var $r : Object

// ══════════════════════════════════════════════════════════════════════
// CONSTRUCTOR - Time shorthand (daily at that time)
// ══════════════════════════════════════════════════════════════════════

$s := cs.Schedule.new(Time("08:30:00"))
ASSERT($s.frequency = "Daily"; "time shorthand: frequency must be Daily")
ASSERT($s.daily.hour = 30600; "time shorthand: hour must be 30600s (08:30)")

$s := cs.Schedule.new(Time("00:00:00"))
ASSERT($s.frequency = "Daily"; "midnight shorthand: frequency must be Daily")
ASSERT($s.daily.hour = 0; "midnight shorthand: hour must be 0")

// ══════════════════════════════════════════════════════════════════════
// CONSTRUCTOR - CRON string
// ══════════════════════════════════════════════════════════════════════

$s := cs.Schedule.new("0 8 * * *")
ASSERT($s.frequency = "Cron"; "cron string: frequency must be Cron")
ASSERT($s.cron = "0 8 * * *"; "cron string: cron expression preserved")

// ══════════════════════════════════════════════════════════════════════
// CONSTRUCTOR - Structured object
// ══════════════════════════════════════════════════════════════════════

$s := cs.Schedule.new({frequency: "Hourly"; hourly: {every: 2; startingAt: "00:00:00"}})
ASSERT($s.frequency = "Hourly"; "object: frequency must be Hourly")
ASSERT($s.hourly.every = 2; "object: hourly.every must be 2")
ASSERT($s.hourly.startingAt = 0; "object: hourly.startingAt must be 0s")

$s := cs.Schedule.new({frequency: "Daily"; daily: {every: 3; hour: "09:00:00"}})
ASSERT($s.frequency = "Daily"; "object daily: frequency must be Daily")
ASSERT($s.daily.every = 3; "object daily: every must be 3")
ASSERT($s.daily.hour = 32400; "object daily: hour must be 32400s (09:00)")

// ISO time string (backup preferences XML format)
$s := cs.Schedule.new({frequency: "Hourly"; hourly: {every: 1; startingAt: "0000-00-00T08:00:00"}})
ASSERT($s.hourly.startingAt = 28800; "ISO time string: parsed to 28800s (08:00)")

// ══════════════════════════════════════════════════════════════════════
// CONSTRUCTOR - Defaults / missing fields
// ══════════════════════════════════════════════════════════════════════

$s := cs.Schedule.new({frequency: "Daily"; daily: {}})
ASSERT($s.daily.every = 1; "object defaults: every defaults to 1")
ASSERT($s.daily.hour = 0; "object defaults: hour defaults to 0")

$s := cs.Schedule.new({frequency: "Weekly"; weekly: {every: 2; wednesday: {active: True; hour: "03:00:00"}}})
ASSERT($s.weekly.every = 2; "object weekly: every=2")
ASSERT($s.weekly.days[2].active = True; "object weekly: wednesday (idx 2) must be active")
ASSERT($s.weekly.days[2].hour = 10800; "object weekly: wednesday hour must be 10800s (03:00)")
ASSERT($s.weekly.days[0].active = False; "object weekly: monday must be inactive")

$s := cs.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "02:00:00"; day: 1}})
ASSERT($s.monthly.day = 1; "object monthly: day=1 (first of month)")

// ══════════════════════════════════════════════════════════════════════
// NEXT RUN - Daily (every 1 day)
// ══════════════════════════════════════════════════════════════════════

// Hour already guaranteed to be in future: one second past current time (wraps to tomorrow if near midnight)
var $futureTime : Integer := $now + 3600  // 1 hour from now
If ($futureTime >= 86400)
	$futureTime := 3600  // use 01:00 if we'd overflow
End if

$s := cs.Schedule.new({frequency: "Daily"; daily: {every: 1; hour: $futureTime}})
$r := $s.nextRun()
ASSERT($r.date >= $today; "daily future: date must be today or later")
ASSERT($r.time = Time($futureTime); "daily future: time must match configured hour")
ASSERT($r.delaySeconds > 0; "daily future: delay must be positive")
ASSERT($r.delaySeconds <= 86400; "daily future: delay must be within 24h")

// Hour in the past: midnight (00:00:00) has almost certainly passed
$s := cs.Schedule.new(Time("00:00:00"))
$r := $s.nextRun()
ASSERT($r.date > $today; "daily midnight: must schedule for tomorrow")
ASSERT($r.time = Time(0); "daily midnight: time must be 00:00:00")
ASSERT($r.delaySeconds > 0; "daily midnight: delay must be positive")

// Every 2 days: next run is at most 2 days away
$s := cs.Schedule.new({frequency: "Daily"; daily: {every: 2; hour: 0}})
$r := $s.nextRun()
ASSERT($r.delaySeconds <= (2 * 86400); "daily every-2: delay must be within 48h")

// ══════════════════════════════════════════════════════════════════════
// NEXT RUN - Hourly
// ══════════════════════════════════════════════════════════════════════

// Every 1 hour starting at 00:00 - next run is within the hour
$s := cs.Schedule.new({frequency: "Hourly"; hourly: {every: 1; startingAt: 0}})
$r := $s.nextRun()
ASSERT($r.delaySeconds > 0; "hourly every-1: delay must be positive")
ASSERT($r.delaySeconds <= 3600; "hourly every-1: delay must be within 1h")

// Every 2 hours - next run is within 2 hours
$s := cs.Schedule.new({frequency: "Hourly"; hourly: {every: 2; startingAt: 0}})
$r := $s.nextRun()
ASSERT($r.delaySeconds > 0; "hourly every-2: delay must be positive")
ASSERT($r.delaySeconds <= 7200; "hourly every-2: delay must be within 2h")

// StartingAt in the future (1h from now): next run is at startingAt today
$s := cs.Schedule.new({frequency: "Hourly"; hourly: {every: 1; startingAt: $futureTime}})
$r := $s.nextRun()
ASSERT($r.delaySeconds > 0; "hourly future start: delay must be positive")

// ══════════════════════════════════════════════════════════════════════
// NEXT RUN - Weekly
// ══════════════════════════════════════════════════════════════════════

// Wednesday only (idx 2): returned date must be a Wednesday (Day number = 4)
$s := cs.Schedule.new({frequency: "Weekly"; weekly: {every: 1; wednesday: {active: True; hour: "02:00:00"}}})
$r := $s.nextRun()
ASSERT($r.delaySeconds > 0; "weekly wednesday: delay must be positive")
ASSERT($r.delaySeconds <= (7 * 86400); "weekly wednesday: delay must be within 7 days")
ASSERT(Day number($r.date) = 4; "weekly wednesday: result must land on Wednesday (Day number=4)")

// Sunday only (idx 6): Day number = 1
$s := cs.Schedule.new({frequency: "Weekly"; weekly: {every: 1; sunday: {active: True; hour: "00:00:00"}}})
$r := $s.nextRun()
ASSERT(Day number($r.date) = 1; "weekly sunday: result must land on Sunday (Day number=1)")

// Two active days (Monday idx 0, Friday idx 4): next run at most 5 days away
$s := cs.Schedule.new({frequency: "Weekly"; weekly: {every: 1; \
	monday: {active: True; hour: "03:00:00"}; \
	friday: {active: True; hour: "03:00:00"}}})
$r := $s.nextRun()
ASSERT($r.delaySeconds <= (5 * 86400); "weekly mon+fri: delay must be within 5 days")
var $dn : Integer := Day number($r.date)
ASSERT(($dn = 2) | ($dn = 6); "weekly mon+fri: result must land on Monday or Friday")

// ══════════════════════════════════════════════════════════════════════
// NEXT RUN - Monthly
// ══════════════════════════════════════════════════════════════════════

// day=1: always lands on the 1st of a month
$s := cs.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "01:00:00"; day: 1}})
$r := $s.nextRun()
ASSERT(Day of($r.date) = 1; "monthly day=1: result must be the 1st")
ASSERT($r.time = Time(3600); "monthly day=1: time must be 01:00:00")

// day=29 sentinel: always lands on the last day of a month
$s := cs.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "00:00:00"; day: 29}})
$r := $s.nextRun()
var $nextDay : Date := $r.date + 1
ASSERT(Day of($nextDay) = 1; "monthly day=29: day after result must be the 1st (i.e. result is last day)")

// day=15: lands on the 15th (every month has >= 15 days)
$s := cs.Schedule.new({frequency: "Monthly"; monthly: {every: 1; hour: "00:00:00"; day: 15}})
$r := $s.nextRun()
ASSERT(Day of($r.date) = 15; "monthly day=15: result must be the 15th")

// ══════════════════════════════════════════════════════════════════════
// NEXT RUN - CRON
// ══════════════════════════════════════════════════════════════════════

// Every minute: delay <= 60s
$s := cs.Schedule.new("* * * * *")
$r := $s.nextRun()
ASSERT($r.delaySeconds > 0; "cron every-min: delay must be positive")
ASSERT($r.delaySeconds <= 60; "cron every-min: delay must be within 60s")

// Daily at 08:00: time must be 08:00:00
$s := cs.Schedule.new("0 8 * * *")
$r := $s.nextRun()
ASSERT($r.time = Time(28800); "cron 0 8 * * *: time must be 08:00:00")
ASSERT($r.delaySeconds <= 86400; "cron 0 8 * * *: delay must be within 24h")

// Daily at 14:30: time must be 14:30:00
$s := cs.Schedule.new("30 14 * * *")
$r := $s.nextRun()
ASSERT($r.time = Time(52200); "cron 30 14 * * *: time must be 14:30:00")

// First of each month: day must be 1
$s := cs.Schedule.new("0 0 1 * *")
$r := $s.nextRun()
ASSERT(Day of($r.date) = 1; "cron 0 0 1 * *: result must be the 1st")
ASSERT($r.time = Time(0); "cron 0 0 1 * *: time must be 00:00:00")

// Every Monday (dow=1): Day number must be 2
$s := cs.Schedule.new("0 8 * * 1")
$r := $s.nextRun()
ASSERT(Day number($r.date) = 2; "cron monday: result must be a Monday (Day number=2)")
ASSERT($r.time = Time(28800); "cron monday: time must be 08:00:00")

// Every weekday (Mon-Fri): Day number in 2..6
$s := cs.Schedule.new("0 9 * * 1-5")
$r := $s.nextRun()
var $dn2 : Integer := Day number($r.date)
ASSERT(($dn2 >= 2) & ($dn2 <= 6); "cron weekdays: result must be Mon-Fri")

// Range of minutes (0,15,30,45): result minute must be 0, 15, 30, or 45
$s := cs.Schedule.new("0,15,30,45 * * * *")
$r := $s.nextRun()
var $min : Integer := ($r.time \ 60) - ($r.time \ 3600 * 60)
ASSERT(($min = 0) | ($min = 15) | ($min = 30) | ($min = 45); \
	"cron 0,15,30,45: minute must be 0, 15, 30, or 45")

// Step notation */2: even hour
$s := cs.Schedule.new("0 */2 * * *")
$r := $s.nextRun()
var $hr : Integer := $r.time \ 3600
ASSERT($hr - ($hr \ 2 * 2) = 0; "cron */2 hours: result hour must be even")

// Invalid CRON (too few fields): fallback is tomorrow at 00:00
$s := cs.Schedule.new("bad cron")
$r := $s.nextRun()
ASSERT($r.date > $today; "invalid cron: fallback must be in the future")

// ══════════════════════════════════════════════════════════════════════
// DELAYSECONDS CONSISTENCY
// ══════════════════════════════════════════════════════════════════════

// delaySeconds() should match nextRun().delaySeconds (within a 1s margin for clock tick)
$s := cs.Schedule.new("0 8 * * *")
$r := $s.nextRun()
var $d : Integer := $s.delaySeconds()
ASSERT(Abs($d - $r.delaySeconds) <= 1; "delaySeconds(): consistent with nextRun().delaySeconds")

// ALERT("All Scheduler tests passed!")
