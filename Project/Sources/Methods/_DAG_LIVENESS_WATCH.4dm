//%attributes = {}
// Lightweight worker-liveness probe for a DAG task attempt. Runs in a
// dedicated worker and posts a "liveness" callback to the orchestrator after
// a short delay. The orchestrator decides whether to fail/retry or re-arm.

#DECLARE($waitSeconds : Integer; $taskName : Text; $attempt : Integer; $orchWorker : Text)

If ($waitSeconds > 0)
	DELAY PROCESS(Current process; $waitSeconds*60)
End if

CALL WORKER($orchWorker; "_DAG_ORCH_CB"; "liveness"; $taskName; $attempt; Null)
