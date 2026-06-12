// Monitor - read-only monitoring facade over live DAG runs, run history and
// scheduler state, plus a tiny HTTP router for the bundled web dashboard.
//
// Construction:
//   cs.Monitor.new($scheduler; $historyRoot)   // both optional
//     $scheduler:   cs.Scheduler - enables snapshot() schedules and trigger()
//     $historyRoot: 4D.Folder    - dag_runs root (default Logs/dag_runs/)
//
// Data API:
//   liveRuns()            -> in-flight runs (from the Storage registry)
//   runs(dag; limit)      -> parsed history documents, newest first
//   lastRun(dag)          -> newest history document or Null
//   stats(dag; limit)     -> {total; success; failed; canceled; successRate;
//                             avgDurationMs; lastState; failureStreak}
//   snapshot()            -> full dashboard payload {now; scheduled; live; dags}
//   trigger(dag; params)  -> cs.DagRun (manual run of a scheduled dag)
//   cancelRun(runId)      -> Boolean (works from any process, no DagRun needed)
//
// Web API (host glue, e.g. in On Web Connection):
//   var $r := cs.sched.Monitor.new($sched; Null).handle($1)
//   WEB SEND TEXT($r.body; $r.contentType)
// Routes under basePath (default "/scheduler"):
//   /                      -> dashboard page (Resources/monitor/index.html)
//   /api/status            -> snapshot()
//   /api/runs/<dag>        -> {dag; runs: [...]}
//   /api/trigger/<dag>     -> {ok; runId}
//   /api/cancel/<runId>    -> {ok}

property scheduler : Object  // cs.Scheduler or Null
property historyRoot : Object  // 4D.Folder - root of per-dag history folders
property basePath : Text  // URL prefix for handle(), default "/scheduler"

Class constructor($scheduler : cs.Scheduler; $historyRoot : Object)

	This.scheduler := $scheduler
	This.historyRoot := Choose($historyRoot # Null; $historyRoot; \
		Folder(fk logs folder).folder("dag_runs"))
	This.basePath := "/scheduler"

	// MARK:-[PUBLIC] - data API

	// In-flight runs as plain snapshots: {runId; dag; trigger; mode; state;
	// startedAt; tasks: {name: {state; attempts; ...}}}, newest first.
Function liveRuns() : Collection

	var $out : Collection := []
	var $reg : Object := Storage.__schedulerRuns__
	If ($reg = Null)
		return $out
	End if
	Use ($reg)
		var $id : Text
		For each ($id; $reg)
			$out.push(OB Copy($reg[$id]))
		End for each
	End use
	return $out.orderBy("runId desc")

	// Parsed run-history documents for one dag, newest first.
Function runs($dagName : Text; $limit : Integer) : Collection

	var $out : Collection := []
	var $folder : 4D.Folder := This.historyRoot.folder($dagName)
	If (Not($folder.exists))
		return $out
	End if
	If ($limit <= 0)
		$limit := 20
	End if
	var $files : Collection := $folder.files().query("extension = :1"; ".json").orderBy("name desc")
	var $file : 4D.File
	For each ($file; $files)
		If ($out.length >= $limit)
			break
		End if
		var $doc : Object := JSON Parse($file.getText("UTF-8"))
		If ($doc # Null)
			$out.push($doc)
		End if
	End for each
	return $out

Function lastRun($dagName : Text) : Object

	var $r : Collection := This.runs($dagName; 1)
	If ($r.length > 0)  // not Choose(): it evaluates both branches
		return $r[0]
	End if
	return Null

	// Aggregates over the newest $limit history documents (default 20).
Function stats($dagName : Text; $limit : Integer) : Object

	var $runs : Collection := This.runs($dagName; $limit)
	var $s : Object := {dag: $dagName; total: $runs.length; success: 0; failed: 0; \
		canceled: 0; successRate: 0; avgDurationMs: 0; lastState: ""; failureStreak: 0}
	var $durations : Integer := 0
	var $finished : Integer := 0
	var $streakOpen : Boolean := True
	var $doc : Object
	For each ($doc; $runs)
		Case of
			: ($doc.state = "success")
				$s.success := $s.success+1
			: ($doc.state = "failed")
				$s.failed := $s.failed+1
			: ($doc.state = "canceled")
				$s.canceled := $s.canceled+1
		End case
		If ($doc.state # "running")
			$finished := $finished+1
			$durations := $durations+Num($doc.durationMs)
		End if
		If ($streakOpen)
			If ($doc.state = "failed")
				$s.failureStreak := $s.failureStreak+1
			Else
				$streakOpen := False
			End if
		End if
	End for each
	If ($runs.length > 0)
		$s.lastState := String($runs[0].state)
	End if
	If ($finished > 0)
		$s.successRate := Round(($s.success/$finished)*100; 0)
		$s.avgDurationMs := Round($durations/$finished; 0)
	End if
	return $s

	// Every dag name known to history, live runs or the scheduler.
Function dagNames() : Collection

	var $names : Collection := []
	If (This.historyRoot.exists)
		var $sub : 4D.Folder
		For each ($sub; This.historyRoot.folders())
			$names.push($sub.name)
		End for each
	End if
	var $live : Object
	For each ($live; This.liveRuns())
		$names.push(String($live.dag))
	End for each
	If (This.scheduler # Null)
		var $task : Object
		For each ($task; This.scheduler._tasks.copy().combine(This.scheduler._extraTasks))
			If ($task.dag # Null)
				$names.push(String($task.name))
			End if
		End for each
	End if
	return $names.distinct()

	// Full dashboard payload.
Function snapshot() : Object

	var $scheduled : Collection := []
	If (This.scheduler # Null)
		var $task : Object
		For each ($task; This.scheduler._tasks.copy().combine(This.scheduler._extraTasks))
			$scheduled.push({name: String($task.name); \
				kind: Choose($task.dag # Null; "dag"; "task"); \
				schedule: This._scheduleText($task.schedule); \
				nextRun: String($task._nextDate; ISO date; ?00:00:00?+Num($task._nextTime)); \
				secondsToNext: (($task._nextDate-Current date)*86400)+($task._nextTime-Num(Current time))})
		End for each
	End if

	var $dags : Collection := []
	var $name : Text
	For each ($name; This.dagNames())
		var $last : Object := This.lastRun($name)
		var $summary : Object := Null
		If ($last # Null)
			$summary := {runId: $last.runId; state: $last.state; startedAt: $last.startedAt; \
				endedAt: $last.endedAt; durationMs: $last.durationMs}
		End if
		$dags.push({name: $name; stats: This.stats($name; 20); lastRun: $summary})
	End for each

	return {now: Timestamp; scheduled: $scheduled; live: This.liveRuns(); dags: $dags}

	// Manually run a dag registered on the scheduler (addDag or schedule.json).
	// Returns the cs.DagRun, or Null when unknown/invalid.
Function trigger($dagName : Text; $params : Object) : cs.DagRun

	If (This.scheduler = Null)
		return Null
	End if
	var $task : Object
	For each ($task; This.scheduler._tasks.copy().combine(This.scheduler._extraTasks))
		If (($task.dag # Null) & ($task.name = $dagName))
			var $run : cs.DagRun := $task.dag.run(Choose($params # Null; $params; $task.params); \
				{trigger: "manual"})
			If ($run # Null)
				$task.lastRun := $run  // keep the scheduler's overlap detection accurate
			End if
			return $run
		End if
	End for each
	return Null

	// Cancel a live run by id - no DagRun object needed: flips the shared
	// cancel flag and pokes the run's orchestrator worker.
Function cancelRun($runId : Text) : Boolean

	var $reg : Object := Storage.__schedulerRuns__
	If ($reg = Null)
		return False
	End if
	var $entry : Object
	Use ($reg)
		$entry := $reg[$runId]
	End use
	If ($entry = Null)
		return False
	End if
	Use ($entry)
		$entry.cancelRequested := True
	End use
	CALL WORKER("DagOrch_"+$runId; "_DAG_ORCH_CB"; "evaluate"; ""; 0; Null)
	return True

	// MARK:-[PUBLIC] - web

	// Minimal router for the dashboard. Returns {status; contentType; body}.
Function handle($url : Text) : Object

	var $path : Text := $url
	var $q : Integer := Position("?"; $path)
	If ($q > 0)
		$path := Substring($path; 1; $q-1)
	End if
	If (Position(This.basePath; $path) = 1)
		$path := Substring($path; Length(This.basePath)+1)
	End if

	var $arg : Text
	Case of
		: (($path = "") | ($path = "/"))
			var $page : 4D.File := File("/RESOURCES/monitor/index.html")
			If ($page.exists)
				return {status: 200; contentType: "text/html; charset=utf-8"; \
					body: $page.getText("UTF-8")}
			End if
			return {status: 404; contentType: "text/plain"; body: "monitor page not found"}

		: ($path = "/api/status")
			return This._json(This.snapshot())

		: (Position("/api/runs/"; $path) = 1)
			$arg := Substring($path; 11)
			return This._json({dag: $arg; runs: This.runs($arg; 20)})

		: (Position("/api/trigger/"; $path) = 1)
			$arg := Substring($path; 14)
			var $run : cs.DagRun := This.trigger($arg; Null)
			If ($run # Null)
				return This._json({ok: True; runId: $run.runId})
			End if
			return {status: 404; contentType: "application/json"; \
				body: JSON Stringify({ok: False; error: "unknown dag or invalid definition: "+$arg})}

		: (Position("/api/cancel/"; $path) = 1)
			$arg := Substring($path; 13)
			return This._json({ok: This.cancelRun($arg)})
	End case
	return {status: 404; contentType: "application/json"; body: "{\"error\":\"not found\"}"}

	// MARK:-[PRIVATE]

Function _json($payload : Object) : Object

	return {status: 200; contentType: "application/json; charset=utf-8"; \
		body: JSON Stringify($payload)}

Function _scheduleText($schedule : cs.Schedule) : Text

	If ($schedule = Null)
		return ""
	End if
	return Choose($schedule.frequency = "Cron"; "cron "+$schedule.cron; $schedule.frequency)
