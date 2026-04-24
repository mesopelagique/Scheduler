// Schedule - defines when a recurring task runs; computes the next occurrence.
//
// Construction:
//   cs.Schedule.new(time)            -> daily at that time
//   cs.Schedule.new("0 8 * * *")     -> standard 5-field CRON expression
//   cs.Schedule.new({...})           -> structured object (see _fromObject)
//
// Structured object shape (all keys lowercase):
//   {
//     frequency: "Hourly" | "Daily" | "Weekly" | "Monthly",
//     hourly:  { every: Integer, startingAt: Time|Text },
//     daily:   { every: Integer, hour: Time|Text },
//     weekly:  { every: Integer, monday: {active:Bool, hour:Time|Text}, tuesday: ... },
//     monthly: { every: Integer, hour: Time|Text, day: Integer }  // day: 1=first, 29=last
//   }
//
// Time values accept: 4D Time scalar, Integer (seconds), or Text "HH:MM:SS" / ISO "...THH:MM:SS".
//
// API:
//   schedule.nextRun()       -> {date: Date, time: Time, delaySeconds: Integer}
//   schedule.delaySeconds()  -> Integer

property frequency : Text
property hourly : Object     // {every: Integer, startingAt: Integer}  - seconds from midnight
property daily : Object      // {every: Integer, hour: Integer}
property weekly : Object     // {every: Integer, days: Collection}  - days[i]: {name,active,hour}
property monthly : Object    // {every: Integer, hour: Integer, day: Integer}
property cron : Text

Class constructor($config : Variant)

	This.hourly := {every: 1; startingAt: 0}
	This.daily := {every: 1; hour: 0}
	This.weekly := {every: 1; days: []}
	This.monthly := {every: 1; hour: 0; day: 1}
	This.cron := ""
	This.frequency := "Daily"

	var $name : Text
	For each ($name; ["Monday"; "Tuesday"; "Wednesday"; "Thursday"; "Friday"; "Saturday"; "Sunday"])
		This.weekly.days.push({name: $name; active: False; hour: 0})
	End for each

	Case of
		: (Value type($config) = Is time)
			This.frequency := "Daily"
			This.daily.hour := Num($config)

		: (Value type($config) = Is text)
			This.frequency := "Cron"
			This.cron := String($config)

		: (Value type($config) = Is object) & ($config # Null)
			This._fromObject($config)
	End case

// MARK:-[PUBLIC]

// Returns {date: Date, time: Time, delaySeconds: Integer}
Function nextRun() : Object

	var $r : Object

	Case of
		: (This.frequency = "Hourly")
			$r := This._nextHourly()
		: (This.frequency = "Daily")
			$r := This._nextDaily()
		: (This.frequency = "Weekly")
			$r := This._nextWeekly()
		: (This.frequency = "Monthly")
			$r := This._nextMonthly()
		: (This.frequency = "Cron")
			$r := This._nextCron()
		Else
			$r := {date: Current date; time: Current time}
	End case

	$r.delaySeconds := (($r.date - Current date) * 86400) + ($r.time - Current time)

	return $r


Function delaySeconds() : Integer

	return This.nextRun().delaySeconds

// MARK:-[PRIVATE - load]

Function _fromObject($obj : Object)

	This.frequency := String($obj.frequency)

	var $h : Object := $obj.hourly
	If ($h # Null)
		This.hourly.every := This._positiveInt($h.every; 1)
		This.hourly.startingAt := This._parseTime($h.startingAt)
	End if

	var $d : Object := $obj.daily
	If ($d # Null)
		This.daily.every := This._positiveInt($d.every; 1)
		This.daily.hour := This._parseTime($d.hour)
	End if

	var $w : Object := $obj.weekly
	If ($w # Null)
		This.weekly.every := This._positiveInt($w.every; 1)
		var $dayNames : Collection := ["Monday"; "Tuesday"; "Wednesday"; "Thursday"; "Friday"; "Saturday"; "Sunday"]
		var $i : Integer
		For ($i; 0; 6)
			var $key : Text := Lowercase($dayNames[$i])
			var $dayObj : Object := $w[$key]
			If ($dayObj # Null)
				This.weekly.days[$i].active := Bool($dayObj.active)
				This.weekly.days[$i].hour := This._parseTime($dayObj.hour)
			End if
		End for
	End if

	var $m : Object := $obj.monthly
	If ($m # Null)
		This.monthly.every := This._positiveInt($m.every; 1)
		This.monthly.hour := This._parseTime($m.hour)
		var $day := Num($m.day)
		This.monthly.day := Choose($day > 0; $day; 1)
	End if

// MARK:-[PRIVATE - next run per frequency]

Function _nextHourly() : Object

	var $startingAt : Integer := Num(This.hourly.startingAt)
	var $step : Integer := This._positiveInt(This.hourly.every; 1) * 3600
	var $now : Integer := Current time

	If ($now < $startingAt)
		return {date: Current date; time: Time($startingAt)}
	End if

	var $elapsed : Integer := $now - $startingAt
	var $k : Integer := ($elapsed \ $step) + 1
	var $nextSecs : Integer := $startingAt + ($k * $step)

	var $date := Current date
	While ($nextSecs >= 86400)
		$nextSecs -= 86400
		$date := $date + 1
	End while

	return {date: $date; time: Time($nextSecs)}


Function _nextDaily() : Object

	var $hour : Integer := Num(This.daily.hour)
	var $N : Integer := This._positiveInt(This.daily.every; 1)
	var $today := Current date
	var $now : Integer := Current time
	var $epoch := !1900-01-01!

	var $days : Integer := $today - $epoch
	var $rem : Integer := $days - (($days \ $N) * $N)

	If ($rem = 0) & ($now < $hour)
		return {date: $today; time: Time($hour)}
	End if

	var $toAdd : Integer := Choose($rem = 0; $N; $N - $rem)

	return {date: $today + $toAdd; time: Time($hour)}


Function _nextWeekly() : Object

	var $today := Current date
	var $now : Integer := Current time
	var $N : Integer := This._positiveInt(This.weekly.every; 1)
	var $epoch := !1900-01-01!

	var $candidate := $today
	var $maxDays : Integer := (7 * $N) + 14
	var $i : Integer
	var $dow4d : Integer
	var $tmp : Integer
	var $idx : Integer
	var $dayDef : Object
	var $weekStart : Date
	var $weeks : Integer
	var $weekRem : Integer
	var $targetHour : Integer

	For ($i; 0; $maxDays - 1)

		// Day number: 1=Sun,2=Mon...7=Sat -> convert to 0=Mon...6=Sun
		$dow4d := Day number($candidate)
		$tmp := $dow4d + 5
		$idx := $tmp - ($tmp \ 7 * 7)
		$dayDef := This.weekly.days[$idx]

		If ($dayDef.active)

			// Check if this is a valid week (anchored at epoch)
			$weekStart := $candidate - $idx
			$weeks := ($weekStart - $epoch) \ 7
			$weekRem := $weeks - ($weeks \ $N * $N)

			If ($weekRem = 0)
				$targetHour := Num($dayDef.hour)
				If ($candidate > $today) | (($candidate = $today) & ($now < $targetHour))
					return {date: $candidate; time: Time($targetHour)}
				End if
			End if

		End if

		$candidate := $candidate + 1

	End for

	return {date: $today + 7; time: Time(0)}


Function _nextMonthly() : Object

	var $now : Integer := Current time
	var $today := Current date
	var $N : Integer := This._positiveInt(This.monthly.every; 1)
	var $hour : Integer := Num(This.monthly.hour)
	var $targetDay : Integer := Num(This.monthly.day)
	var $year : Integer := Year of($today)
	var $month : Integer := Month of($today)
	var $maxIter : Integer := ($N * 12) + 13
	var $i : Integer
	var $monthsSinceEpoch : Integer
	var $rem : Integer
	var $runDate : Date

	If ($targetDay < 1)
		$targetDay := 1
	End if

	For ($i; 0; $maxIter - 1)

		$monthsSinceEpoch := ($year - 1900) * 12 + ($month - 1)
		$rem := $monthsSinceEpoch - ($monthsSinceEpoch \ $N * $N)

		If ($rem = 0)
			$runDate := This._monthlyTargetDate($year; $month; $targetDay)
			If ($runDate > $today) | (($runDate = $today) & ($now < $hour))
				return {date: $runDate; time: Time($hour)}
			End if
		End if

		$month += 1
		If ($month > 12)
			$month := 1
			$year += 1
		End if

	End for

	return {date: $today + 30; time: Time(0)}


Function _nextCron() : Object

	var $parts : Collection := Split string(This.cron; " ")
	If ($parts.length < 5)
		return {date: Current date + 1; time: Time(0)}
	End if

	var $fMin : Collection := This._parseCronField(String($parts[0]); 0; 59)
	var $fHour : Collection := This._parseCronField(String($parts[1]); 0; 23)
	var $fDom : Collection := This._parseCronField(String($parts[2]); 1; 31)
	var $fMonth : Collection := This._parseCronField(String($parts[3]); 1; 12)
	var $fDow : Collection := This._parseCronField(String($parts[4]); 0; 7)

	// Normalize DOW: both 0 and 7 mean Sunday
	var $idx7 : Integer := $fDow.indexOf(7)
	If ($idx7 >= 0)
		$fDow.remove($idx7)
		If ($fDow.indexOf(0) < 0)
			$fDow.push(0)
		End if
	End if

	var $domWild : Boolean := ($fDom.length = 0)
	var $dowWild : Boolean := ($fDow.length = 0)

	// Start from next minute
	var $sec : Integer := ((Current time + 60) \ 60) * 60
	var $date := Current date
	If ($sec >= 86400)
		$sec := $sec - 86400
		$date := $date + 1
	End if

	var $startHour : Integer := $sec \ 3600
	var $startMin : Integer := ($sec \ 60) - ($startHour * 60)

	var $maxDays : Integer := 366 * 2
	var $dayIter : Integer
	var $mo : Integer
	var $dom : Integer
	var $dow : Integer
	var $dayOk : Boolean
	var $h : Integer
	var $minFrom : Integer
	var $mn : Integer

	For ($dayIter; 0; $maxDays - 1)

		$mo := Month of($date)
		$dom := Day of($date)
		$dow := Day number($date) - 1  // 0=Sun...6=Sat

		Case of
			: ($domWild & $dowWild)
				$dayOk := True
			: ($domWild)
				$dayOk := This._cronFieldMatches($fDow; $dow)
			: ($dowWild)
				$dayOk := This._cronFieldMatches($fDom; $dom)
			Else
				$dayOk := This._cronFieldMatches($fDom; $dom) | This._cronFieldMatches($fDow; $dow)
		End case

		If (This._cronFieldMatches($fMonth; $mo) & $dayOk)

			For ($h; $startHour; 23)
				If (This._cronFieldMatches($fHour; $h))
					$minFrom := Choose($h = $startHour; $startMin; 0)
					For ($mn; $minFrom; 59)
						If (This._cronFieldMatches($fMin; $mn))
							return {date: $date; time: Time(($h * 3600) + ($mn * 60))}
						End if
					End for
				End if
			End for

		End if

		$date := $date + 1
		$startHour := 0
		$startMin := 0

	End for

	return {date: Current date + 1; time: Time(0)}

// MARK:-[PRIVATE - helpers]

Function _monthlyTargetDate($year : Integer; $month : Integer; $day : Integer) : Date
	// Navigate forward from first of current month using the "+32 then snap" trick,
	// which avoids locale-sensitive Date(string) parsing entirely.

	var $first : Date := Current date - Day of(Current date) + 1
	var $maxIter : Integer := 1200
	var $i : Integer

	For ($i; 0; $maxIter)

		If (Year of($first) = $year) & (Month of($first) = $month)

			// Last day of this month: add 32 days (always lands in next month), snap back to 1st, subtract 1
			var $next32 : Date := $first + 32
			var $lastDay : Integer := Day of($next32 - Day of($next32))
			var $d : Integer := Choose($day = 29; $lastDay; Choose($day <= $lastDay; $day; $lastDay))
			return $first + $d - 1

		End if

		// Advance one month
		var $next : Date := $first + 32
		$first := $next - Day of($next) + 1

	End for

	return Current date + 30


Function _parseCronField($field : Text; $min : Integer; $max : Integer) : Collection
	// Returns empty collection (= any value matches) for "*", or set of valid integers.

	If ($field = "*")
		return []
	End if

	var $result : Collection := []
	var $parts : Collection := Split string($field; ",")
	var $part : Text
	var $step : Integer
	var $rangePart : Text
	var $slashParts : Collection
	var $from : Integer
	var $to : Integer
	var $rangeParts : Collection
	var $v : Integer

	For each ($part; $parts)

		$step := 1
		$rangePart := $part

		If (Position("/"; $part) > 0)
			$slashParts := Split string($part; "/")
			$rangePart := String($slashParts[0])
			$step := Num($slashParts[1])
			If ($step < 1)
				$step := 1
			End if
		End if

		$from := $min
		$to := $max

		Case of
			: ($rangePart = "*")
				// full range with step - from/to already set
			: (Position("-"; $rangePart) > 0)
				$rangeParts := Split string($rangePart; "-")
				$from := Num($rangeParts[0])
				$to := Num($rangeParts[1])
			Else
				$from := Num($rangePart)
				$to := $from
		End case

		$v := $from
		While ($v <= $to)
			$result.push($v)
			$v += $step
		End while

	End for each

	return $result


Function _cronFieldMatches($field : Collection; $value : Integer) : Boolean

	If ($field.length = 0)
		return True  // wildcard
	End if
	return $field.includes($value)


Function _parseTime($v : Variant) : Integer
	// Normalizes a time value to integer seconds from midnight.
	// Accepts: 4D Time, Integer/Real (seconds), or Text "HH:MM:SS" / "...THH:MM:SS"

	var $type : Integer := Value type($v)
	var $txt : Text
	var $tPos : Integer
	var $hms : Collection

	Case of
		: ($type = Is time)
			return Num($v)

		: ($type = Is real)
			return Num($v)

		: ($type = Is text)
			$txt := String($v)
			$tPos := Position("T"; $txt)
			If ($tPos > 0)
				$txt := Substring($txt; $tPos + 1)
			End if
			// $txt is now "HH:MM:SS"
			$hms := Split string($txt; ":")
			If ($hms.length >= 2)
				return (Num($hms[0]) * 3600) + (Num($hms[1]) * 60) + Num($hms[2])
			End if
	End case

	return 0


Function _positiveInt($v : Variant; $default : Integer) : Integer

	var $n : Integer := Num($v)
	return Choose($n >= 1; $n; $default)
