# Schedule

Defines when a recurring task runs and computes the next occurrence (daily time, 5-field cron, or structured Hourly/Daily/Weekly/Monthly object).

## Description

### Constructor

```4d
cs.sched.Schedule.new($config : Variant) : cs.sched.Schedule
```

| `$config` | Frequency | Example |
|---|---|---|
| `Time` scalar | `Daily` at that time | `cs.sched.Schedule.new(Time("08:30:00"))` |
| `Text` (5-field cron) | `Cron` | `cs.sched.Schedule.new("0 8 * * 1-5")` |
| `Object` | From its `frequency` field | see below |

### Structured object shape

```json
{
  "frequency": "Hourly | Daily | Weekly | Monthly",
  "hourly":  { "every": 2, "startingAt": "08:00:00" },
  "daily":   { "every": 1, "hour": "09:00:00" },
  "weekly":  { "every": 1, "monday": { "active": true, "hour": "03:00:00" } },
  "monthly": { "every": 1, "hour": "02:00:00", "day": 1 }
}
```

Time values accept a 4D `Time` scalar, an `Integer` (seconds from midnight), or a `Text` in `"HH:MM:SS"` or ISO `"...THH:MM:SS"` format. `monthly.day`: `1`–`28` = that calendar day, `29` = last day of the month.

### Cron expressions

Standard 5-field syntax `minute hour day-of-month month day-of-week` with `*`, ranges (`1-5`), lists (`0,15,30,45`) and steps (`*/2`, `1-5/2`). Day-of-week `0` and `7` both mean Sunday. When both day fields are restricted, a day matches if **either** matches (standard cron OR semantics).

### Properties

| Property | Type | Description |
|---|---|---|
| `frequency` | Text | `"Hourly"` \| `"Daily"` \| `"Weekly"` \| `"Monthly"` \| `"Cron"` |
| `hourly` | Object | `{every: Integer; startingAt: Integer}` — seconds from midnight |
| `daily` | Object | `{every: Integer; hour: Integer}` |
| `weekly` | Object | `{every: Integer; days: Collection}` — `days[i]: {name; active; hour}` |
| `monthly` | Object | `{every: Integer; hour: Integer; day: Integer}` |
| `cron` | Text | The cron expression (`Cron` frequency) |

### Functions

#### nextRun() : Object

Returns the next occurrence as `{date: Date; time: Time; delaySeconds: Integer}`.

#### delaySeconds() : Integer

Shorthand for `nextRun().delaySeconds`.

## Example

```4d
// Every Wednesday and Friday at 03:00
var $s : cs.sched.Schedule := cs.sched.Schedule.new({frequency: "Weekly"; weekly: {\
	every: 1; \
	wednesday: {active: True; hour: "03:00:00"}; \
	friday: {active: True; hour: "03:00:00"}}})

var $r : Object := $s.nextRun()
// $r.date / $r.time -> next occurrence, $r.delaySeconds -> seconds from now
```
