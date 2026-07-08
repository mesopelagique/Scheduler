// DagRun - one execution instance of a cs.Dag, including the orchestrator.
//
// Created by cs.Dag.run(); do not instantiate directly.
//
// ── Process topology (parallel mode) ─────────────────────────────────────────
//   1 orchestrator worker  "DagOrch_<runId>"
//   1 task worker per task "DagTask_<runId>_<taskName>"  (created at dispatch)
//   1 timer worker         "DagTmo_<runId>_<taskName>"   (only when timeoutSeconds > 0)
//
// Task workers execute _DAG_EXEC_TASK and always call back to the orchestrator
// worker (CALL WORKER + captured formula), so orchestration is single-threaded:
// _states/_results are touched only inside the orchestrator worker. Other
// processes read the shared mirror This._shared (under Use) through the public
// API below. The run end is announced through a 4D.Signal.
//
// ── Task states ──────────────────────────────────────────────────────────────
//   pending -> (queued) -> running <-> retryWait -> success | failed
//   skipped         (trigger rule decided not to run, or run canceled)
//   upstreamFailed  (allSuccess/noneFailed dependency failed - cascades)
//
// ── Public API (safe from any process) ───────────────────────────────────────
//   run.wait(timeoutSeconds)  -> Boolean   blocks until the run ends
//   run.state()               -> "running" | "success" | "failed" | "canceled"
//   run.isFinished()          -> Boolean
//   run.info()                -> snapshot {state; startedAt; endedAt; tasks: {name: {...}}}
//   run.result(taskName)      -> a finished task's return value (after completion)
//   run.cancel()              -> aborts running tasks, skips the rest
//
// Each run writes a JSON log to dag.historyFolder (default Logs/dag_runs/<dag>/<runId>.json).

property runId : Text
property trigger : Text  // "manual" | "schedule"
property mode : Text  // "parallel" | "inline"
property dag : Object  // cs.Dag - orchestrator-owned once started (parallel mode)
property runParams : Object  // run-time params, merged over dag/task params
property _shared : Object  // shared mirror read by other processes
property _signal : Object  // 4D.Signal, triggered once at run end
property _states : Object  // taskName -> {state; attempts; startedAt; endedAt; durationMs; error}
property _results : Object  // taskName -> Variant (XCom store)
property _order : Collection  // of Text - topological order
property _runningCount : Integer
property _finished : Boolean
property _startedAt : Text
property _startedMs : Integer

Class constructor($dag : cs.Dag; $params : Object; $options : Object)

	This.dag := $dag
	This.runParams := Choose($params # Null; $params; {})
	This.trigger := "manual"
	This.mode := "parallel"
	If ($options # Null)
		If (String($options.trigger) # "")
			This.trigger := String($options.trigger)
		End if
		If (String($options.mode) # "")
			This.mode := String($options.mode)
		End if
	End if

	var $stamp : Text := String(Current date; ISO date; Current time)  // "2026-06-11T10:30:00"
	$stamp := Replace string($stamp; "-"; "")
	$stamp := Replace string($stamp; ":"; "")
	$stamp := Replace string($stamp; "T"; "_")
	This.runId := $dag.name+"_"+$stamp+"_"+String(Milliseconds)

	This._order := $dag._order.copy()
	This._states := {}
	This._results := {}
	This._runningCount := 0
	This._finished := False
	This._startedAt := ""
	This._startedMs := 0

	This._signal := New signal("DagRun "+This.runId)
	This._shared := New shared object("state"; "pending"; "startedAt"; ""; "endedAt"; ""; \
		"cancelRequested"; False; "resultsJson"; "")
	Use (This._shared)
		This._shared.tasks := New shared object
	End use

	// MARK:-[PUBLIC]

	// Block until the run ends. $timeoutSeconds <= 0 waits indefinitely.
	// Returns True when the run is finished.
Function wait($timeoutSeconds : Real) : Boolean

	If (This.isFinished())
		return True
	End if
	If ($timeoutSeconds > 0)
		return This._signal.wait($timeoutSeconds)
	End if
	return This._signal.wait()

Function state() : Text

	var $s : Text
	Use (This._shared)
		$s := String(This._shared.state)
	End use
	return $s

Function isFinished() : Boolean

	var $s : Text := This.state()
	return ($s = "success") | ($s = "failed") | ($s = "canceled")

	// Deep snapshot of the run: {runId; dag; trigger; state; startedAt; endedAt;
	// tasks: {taskName: {state; attempts; startedAt; endedAt; durationMs; error}}}
Function info() : Object

	var $copy : Object
	Use (This._shared)
		$copy := OB Copy(This._shared)
	End use
	$copy.runId := This.runId
	$copy.dag := This.dag.name
	$copy.trigger := This.trigger
	return $copy

	// A finished task's return value (XCom). Available once the run is finished.
Function result($taskName : Text) : Variant

	var $json : Text
	Use (This._shared)
		$json := String(This._shared.resultsJson)
	End use
	If ($json = "")
		return Null
	End if
	var $all : Object := JSON Parse($json)
	If ($all = Null)
		return Null
	End if
	return $all[$taskName]

	// Request cancelation: aborts running tasks, skips pending ones, ends the run.
Function cancel()

	Use (This._shared)
		This._shared.cancelRequested := True
	End use
	If ((This.mode # "inline") & (Not(This.isFinished())))
		CALL WORKER(This._orchWorkerName(); "_DAG_ORCH_CB"; "evaluate"; ""; 0; Null)
	End if

	// MARK:-[PRIVATE] - bootstrap

	// Called by cs.Dag.run(). Parallel: hands This to the orchestrator worker and
	// returns immediately. Inline: runs the whole DAG in the current process.
Function _start()

	This._startedAt := Timestamp
	This._startedMs := Milliseconds
	Use (This._shared)
		This._shared.state := "running"
		This._shared.startedAt := This._startedAt
	End use
	If (This.mode = "inline")
		This._orchestrate()
	Else
		// CALL WORKER copies object parameters: the orchestrator worker gets its
		// own private copy of This, the authoritative instance for the whole run.
		// Other processes only observe the run through the shared members
		// (_shared, _signal), which cross the copy by reference.
		CALL WORKER(This._orchWorkerName(); "_DAG_ORCH_BOOT"; This)
	End if

	// MARK:-[PRIVATE] - orchestration (orchestrator worker only in parallel mode)

Function _orchestrate()

	var $task : cs.DagTask
	For each ($task; This.dag.tasks)
		This._states[$task.name] := {state: "pending"; attempts: 0; startedAt: ""; \
			endedAt: ""; durationMs: 0; error: Null; lastOutcome: Null}
		This._mirrorTask($task.name)
	End for each
	This._writeHistory()  // initial "running" file, for crash visibility
	This._evaluatePending()

	// Re-evaluate every non-terminal task until nothing changes, then check
	// for termination. Runs after every state transition.
Function _evaluatePending()

	If (This._finished)
		return
	End if
	If (This._cancelRequested())
		This._cancelAll()
		return
	End if

	var $progress : Boolean := True
	While ($progress)
		$progress := False
		var $name : Text
		For each ($name; This._order)
			var $st : Object := This._states[$name]
			If (($st.state = "pending") | ($st.state = "queued"))
				var $decision : Text := This._evaluateRule(This.dag.task($name))
				Case of
					: ($decision = "ready")
						If ((This.mode # "inline") & (This.dag.maxParallel > 0) & \
							(This._runningCount >= This.dag.maxParallel))
							$st.state := "queued"
							This._mirrorTask($name)
						Else
							If (This.mode = "inline")
								This._execInline($name)
							Else
								This._dispatch($name)
							End if
							$progress := True
						End if
					: (($decision = "skipped") | ($decision = "upstreamFailed"))
						$st.state := $decision
						This._mirrorTask($name)
						$progress := True
				End case
			End if
		End for each
		If (This._cancelRequested())
			This._cancelAll()
			return
		End if
	End while

	If (This._allTerminal())
		This._finish("")
	End if

	// Evaluate a task's trigger rule against its direct upstream states.
	// Returns "ready" | "wait" | "skipped" | "upstreamFailed".
Function _evaluateRule($task : cs.DagTask) : Text

	var $total : Integer := $task.dependsOn.length
	If ($total = 0)
		return "ready"
	End if

	var $terminal : Integer := 0
	var $success : Integer := 0
	var $failedLike : Integer := 0  // failed | upstreamFailed
	var $skipped : Integer := 0
	var $dep : Text
	For each ($dep; $task.dependsOn)
		var $s : Text := This._states[$dep].state
		Case of
			: ($s = "success")
				$terminal := $terminal+1
				$success := $success+1
			: (($s = "failed") | ($s = "upstreamFailed"))
				$terminal := $terminal+1
				$failedLike := $failedLike+1
			: ($s = "skipped")
				$terminal := $terminal+1
				$skipped := $skipped+1
		End case
	End for each

	Case of
		: ($task.triggerRule = "allSuccess")
			If (($failedLike > 0) | ($skipped > 0))
				return "upstreamFailed"
			End if
			return Choose($success = $total; "ready"; "wait")

		: ($task.triggerRule = "allDone")
			return Choose($terminal = $total; "ready"; "wait")

		: ($task.triggerRule = "oneSuccess")
			If ($success > 0)
				return "ready"
			End if
			return Choose($terminal = $total; "skipped"; "wait")

		: ($task.triggerRule = "oneFailed")
			If ($failedLike > 0)
				return "ready"
			End if
			return Choose($terminal = $total; "skipped"; "wait")

		: ($task.triggerRule = "noneFailed")
			If ($failedLike > 0)
				return "upstreamFailed"
			End if
			return Choose($terminal = $total; "ready"; "wait")
	End case
	return "wait"

	// Fire one attempt of a task in its dedicated worker (parallel mode).
Function _dispatch($name : Text)

	var $task : cs.DagTask := This.dag.task($name)
	var $st : Object := This._states[$name]
	$st.attempts := $st.attempts+1
	var $delay : Integer := Choose($st.attempts > 1; $task.retryDelay; 0)
	$st.state := Choose($delay > 0; "retryWait"; "running")
	$st.startedAt := Timestamp
	This._runningCount := This._runningCount+1
	This._mirrorTask($name)

	var $payload : Object := {runId: This.runId; taskName: $name; attempt: $st.attempts; \
		delaySeconds: $delay; method: $task.method; \
		context: This._buildContext($task; $st.attempts); orchWorker: This._orchWorkerName()}
	CALL WORKER(This._taskWorkerName($name); "_DAG_EXEC_TASK"; $payload; $task.formula)
	CALL WORKER(This._livenessWorkerName($name); "_DAG_LIVENESS_WATCH"; \
		This._livenessProbeSeconds(); $name; $st.attempts; This._orchWorkerName())
	This._emitEvent("task_dispatched"; {task: $name; attempt: $st.attempts; \
		delaySeconds: $delay})

	If ($task.timeoutSeconds > 0)
		CALL WORKER(This._timerWorkerName($name); "_DAG_TIMEOUT_WATCH"; \
			$delay+$task.timeoutSeconds; $name; $st.attempts; This._orchWorkerName())
	End if

	// Callback from the task worker when execution actually begins
	// (after a possible retry delay).
Function _onTaskStarted($name : Text; $attempt : Integer)

	If (This._finished)
		return
	End if
	var $st : Object := This._states[$name]
	If ($st = Null)
		return
	End if
	If ($st.attempts # $attempt)  // stale
		return
	End if
	If ($st.state = "retryWait")
		$st.state := "running"
	End if
	$st.startedAt := Timestamp
	This._mirrorTask($name)
	This._emitEvent("task_started"; {task: $name; attempt: $attempt})

	// Callback from the task worker when an attempt ends (also reused by the
	// timeout path). $outcome: {state: "success"|"failed"; result; error; durationMs}.
Function _onTaskDone($name : Text; $attempt : Integer; $outcome : Object)

	If (This._finished)
		return
	End if
	var $st : Object := This._states[$name]
	If ($st = Null)
		return
	End if
	If ($st.attempts # $attempt)  // stale (a newer attempt is underway)
		return
	End if
	If (($st.state # "running") & ($st.state # "retryWait"))  // stale (already recorded)
		return
	End if

	var $task : cs.DagTask := This.dag.task($name)
	This._runningCount := This._runningCount-1
	$st.endedAt := Timestamp
	$st.durationMs := Num($outcome.durationMs)
	$st.lastOutcome := $outcome

	If (String($outcome.state) = "success")
		$st.state := "success"
		$st.error := Null
		This._results[$name] := $outcome.result
		This._mirrorTask($name)
		This._emitEvent("task_success"; {task: $name; attempt: $attempt; \
			durationMs: $st.durationMs})
	Else
		$st.error := $outcome.error
		If ($st.attempts < ($task.retries+1))
			This._emitEvent("task_retry_scheduled"; {task: $name; attempt: $attempt; \
				nextAttempt: $attempt+1; retryDelaySeconds: $task.retryDelay; \
				error: $st.error; details: $outcome.errorDetails})
			This._dispatch($name)  // next attempt, delayed by retryDelay in the worker
		Else
			$st.state := "failed"
			This._mirrorTask($name)
			This._emitEvent("task_failed"; {task: $name; attempt: $attempt; \
				durationMs: $st.durationMs; error: $st.error; details: $outcome.errorDetails})
		End if
	End if
	This._evaluatePending()

	// Callback from the timer worker. Best-effort: if the attempt is still
	// running past its budget, abort the task worker and record a failure.
Function _onTimeoutCheck($name : Text; $attempt : Integer)

	If (This._finished)
		return
	End if
	var $st : Object := This._states[$name]
	If ($st = Null)
		return
	End if
	If ($st.attempts # $attempt)
		return
	End if
	If (($st.state # "running") & ($st.state # "retryWait"))
		return
	End if

	var $pid : Integer := Process number(This._taskWorkerName($name))
	If ($pid > 0)
		ABORT PROCESS BY ID($pid)
	End if
	var $task : cs.DagTask := This.dag.task($name)
	This._onTaskDone($name; $attempt; {state: "failed"; result: Null; \
		error: "timeout after "+String($task.timeoutSeconds)+"s"; \
		durationMs: $task.timeoutSeconds*1000; \
		errorDetails: {kind: "timeout"; timeoutSeconds: $task.timeoutSeconds}})

	// Callback from the liveness watcher. If the worker vanished before reporting
	// completion, fail this attempt so retry policy can take over.
Function _onLivenessCheck($name : Text; $attempt : Integer)

	If (This._finished)
		return
	End if
	var $st : Object := This._states[$name]
	If ($st = Null)
		return
	End if
	If ($st.attempts # $attempt)
		return
	End if
	If (($st.state # "running") & ($st.state # "retryWait"))
		return
	End if

	var $pid : Integer := Process number(This._taskWorkerName($name))
	If ($pid <= 0)
		This._emitEvent("task_worker_missing"; {task: $name; attempt: $attempt})
		This._onTaskDone($name; $attempt; {state: "failed"; result: Null; \
			error: "task worker exited unexpectedly"; durationMs: 0; \
			errorDetails: {kind: "workerMissing"}})
		return
	End if

	CALL WORKER(This._livenessWorkerName($name); "_DAG_LIVENESS_WATCH"; \
		This._livenessProbeSeconds(); $name; $attempt; This._orchWorkerName())

	// Run one task to a terminal state in the current process (inline mode).
Function _execInline($name : Text)

	var $task : cs.DagTask := This.dag.task($name)
	var $st : Object := This._states[$name]
	var $ctx : Object
	var $result : Variant
	var $errText : Text
	var $errors : Collection
	var $startMs : Integer

	Repeat
		$st.attempts := $st.attempts+1
		If (($st.attempts > 1) & ($task.retryDelay > 0))
			$st.state := "retryWait"
			This._mirrorTask($name)
			DELAY PROCESS(Current process; $task.retryDelay*60)
		End if
		$st.state := "running"
		$st.startedAt := Timestamp
		This._mirrorTask($name)

		$startMs := Milliseconds
		$errText := ""
		$ctx := This._buildContext($task; $st.attempts)
		Try
			If ($task.formula # Null)
				$result := $task.formula.call(Null; $ctx)
			Else
				EXECUTE METHOD($task.method; $result; $ctx)
			End if
		Catch
			$errors := Last errors
			$errText := "unknown error"
			If ($errors # Null)
				If ($errors.length > 0)
					$errText := String($errors[0].message)
				End if
			End if
		End try

		$st.endedAt := Timestamp
		$st.durationMs := Milliseconds-$startMs
		If ($errText = "")
			$st.state := "success"
			$st.error := Null
			This._results[$name] := $result
		Else
			$st.error := $errText
			If ($st.attempts >= ($task.retries+1))
				$st.state := "failed"
			End if
		End if
		This._mirrorTask($name)
	Until (($st.state = "success") | ($st.state = "failed"))

	// Skip every non-terminal task, abort running workers, end as "canceled".
Function _cancelAll()

	If (This._finished)
		return
	End if
	var $name : Text
	For each ($name; This._order)
		var $st : Object := This._states[$name]
		Case of
			: (($st.state = "pending") | ($st.state = "queued"))
				$st.state := "skipped"
				$st.error := "canceled"
				This._mirrorTask($name)
			: (($st.state = "running") | ($st.state = "retryWait"))
				If (This.mode # "inline")
					var $pid : Integer := Process number(This._taskWorkerName($name))
					If ($pid > 0)
						ABORT PROCESS BY ID($pid)
					End if
				End if
				$st.state := "skipped"
				$st.error := "canceled"
				$st.endedAt := Timestamp
				This._mirrorTask($name)
		End case
	End for each
	This._finish("canceled")

	// End the run: final state, history log, shared mirror, signal, worker cleanup.
Function _finish($state : Text)

	If (This._finished)
		return
	End if
	This._finished := True

	var $final : Text := $state
	var $name : Text
	If ($final = "")
		$final := "success"
		For each ($name; This._order)
			If (This._states[$name].state = "failed")
				$final := "failed"
			End if
		End for each
	End if

	var $resultsJson : Text
	Try
		$resultsJson := JSON Stringify(This._results)
	Catch
		$resultsJson := "{}"
	End try

	Use (This._shared)
		This._shared.state := $final
		This._shared.endedAt := Timestamp
		This._shared.resultsJson := $resultsJson
	End use
	This._emitEvent("run_finished"; {state: $final})

	This._writeHistory()
	This._signal.trigger()

	If (This.mode # "inline")
		var $pid : Integer
		For each ($name; This._order)
			$pid := Process number(This._taskWorkerName($name))
			If ($pid > 0)
				KILL WORKER(This._taskWorkerName($name))
			End if
			$pid := Process number(This._timerWorkerName($name))
			If ($pid > 0)
				ABORT PROCESS BY ID($pid)  // may be mid-DELAY; free it immediately
			End if
			$pid := Process number(This._livenessWorkerName($name))
			If ($pid > 0)
				ABORT PROCESS BY ID($pid)
			End if
		End for each
		$pid := Process number(This._orchWorkerName())
		If ($pid > 0)
			KILL WORKER(This._orchWorkerName())  // dies after the current message
		End if
	End if

	// MARK:-[PRIVATE] - helpers

	// Context object passed to every task action ($1). Plain deep copy:
	// user code never touches shared state.
Function _buildContext($task : cs.DagTask; $attempt : Integer) : Object

	var $params : Object := {}
	var $key : Text
	For each ($key; This.dag.params)
		$params[$key] := This.dag.params[$key]
	End for each
	For each ($key; $task.params)
		$params[$key] := $task.params[$key]
	End for each
	For each ($key; This.runParams)
		$params[$key] := This.runParams[$key]
	End for each

	var $upstream : Object := {}
	var $dep : Text
	For each ($dep; $task.dependsOn)
		$upstream[$dep] := {state: This._states[$dep].state; result: This._results[$dep]}
	End for each

	return OB Copy({run: {id: This.runId; dagName: This.dag.name; trigger: This.trigger; \
		startedAt: This._startedAt; attempt: $attempt}; \
		task: {name: $task.name; retries: $task.retries}; \
		params: $params; upstream: $upstream})

Function _cancelRequested() : Boolean

	var $c : Boolean
	Use (This._shared)
		$c := Bool(This._shared.cancelRequested)
	End use
	return $c

Function _allTerminal() : Boolean

	var $name : Text
	For each ($name; This._order)
		var $s : Text := This._states[$name].state
		If (($s = "pending") | ($s = "queued") | ($s = "running") | ($s = "retryWait"))
			return False
		End if
	End for each
	return True

	// Copy one task's private state into the shared mirror.
Function _mirrorTask($name : Text)

	var $st : Object := This._states[$name]
	Use (This._shared)
		If (This._shared.tasks[$name] = Null)
			This._shared.tasks[$name] := New shared object
		End if
		var $t : Object := This._shared.tasks[$name]
		$t.state := $st.state
		$t.attempts := $st.attempts
		$t.startedAt := $st.startedAt
		$t.endedAt := $st.endedAt
		$t.durationMs := $st.durationMs
		$t.error := $st.error
		$t.lastOutcome := $st.lastOutcome
	End use

	// Write the run-history JSON. Called once at start ("running") and once at
	// the end. I/O or serialization problems never break a run.
Function _writeHistory()

	Try
		var $folder : 4D.Folder := This.dag.historyFolder
		If ($folder = Null)
			$folder := Folder(fk logs folder).folder("dag_runs").folder(This.dag.name)
		End if
		$folder.create()

		var $state : Text := This.state()
		var $doc : Object := {runId: This.runId; dag: This.dag.name; state: $state; \
			trigger: This.trigger; params: This.runParams; startedAt: This._startedAt; \
			endedAt: ""; durationMs: 0; tasks: []}
		If (This._finished)
			Use (This._shared)
				$doc.endedAt := String(This._shared.endedAt)
			End use
			$doc.durationMs := Milliseconds-This._startedMs
		End if

		var $name : Text
		For each ($name; This._order)
			var $st : Object := This._states[$name]
			var $task : cs.DagTask := This.dag.task($name)
			$doc.tasks.push({name: $name; state: $st.state; attempts: $st.attempts; \
				retries: $task.retries; startedAt: $st.startedAt; endedAt: $st.endedAt; \
				durationMs: $st.durationMs; error: $st.error; \
				lastOutcome: $st.lastOutcome; result: This._results[$name]})
		End for each

		var $json : Text
		Try
			$json := JSON Stringify($doc; *)
		Catch
			var $entry : Object
			var $probe : Text
			For each ($entry; $doc.tasks)
				Try
					$probe := JSON Stringify({result: $entry.result})
				Catch
					$entry.result := "<not serializable>"
				End try
			End for each
			$json := JSON Stringify($doc; *)
		End try

		$folder.file(This.runId+".json").setText($json)
	Catch
		// never let history logging break a run
	End try

Function _orchWorkerName() : Text

	return "DagOrch_"+This.runId

Function _taskWorkerName($name : Text) : Text

	return "DagTask_"+This.runId+"_"+$name

Function _timerWorkerName($name : Text) : Text

	return "DagTmo_"+This.runId+"_"+$name

Function _livenessWorkerName($name : Text) : Text

	return "DagLive_"+This.runId+"_"+$name

Function _livenessProbeSeconds() : Integer

	return 5

Function _emitEvent($event : Text; $payload : Object)

	If (String(This.dag.observerMethod) = "")
		return
	End if
	var $eventObj : Object := {event: $event; dag: This.dag.name; runId: This.runId; \
		timestamp: Timestamp; payload: Choose($payload # Null; $payload; {})}
	Try
		var $discard : Variant
		EXECUTE METHOD(This.dag.observerMethod; $discard; OB Copy($eventObj))
	Catch
		// observer callbacks are best-effort and must never break orchestration
	End try
