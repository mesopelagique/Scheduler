//%attributes = {}
// Callback entry point of a DAG orchestrator worker. Task and timer workers
// (and cancel()) post messages here; the authoritative cs.DagRun instance is
// the process variable set by _DAG_ORCH_BOOT. Runs are single-threaded by
// construction: every state mutation happens in this worker, message by message.

#DECLARE($kind : Text; $name : Text; $attempt : Integer; $outcome : Object)

// __dagRun__ is the worker's process variable, declared in _DAG_ORCH_BOOT
If (__dagRun__ = Null)
	// stale message resurrected a finished orchestrator - drop the worker
	KILL WORKER(Current process name)
	return
End if

Case of
	: ($kind = "started")
		__dagRun__._onTaskStarted($name; $attempt)
	: ($kind = "done")
		__dagRun__._onTaskDone($name; $attempt; $outcome)
	: ($kind = "timeout")
		__dagRun__._onTimeoutCheck($name; $attempt)
	: ($kind = "liveness")
		__dagRun__._onLivenessCheck($name; $attempt)
	: ($kind = "evaluate")  // cancel() poke
		__dagRun__._evaluatePending()
End case
