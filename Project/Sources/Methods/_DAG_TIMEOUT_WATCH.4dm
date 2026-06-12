//%attributes = {}
// Best-effort per-attempt timeout watch for a DAG task. Runs inside a
// dedicated timer worker, posted by cs.DagRun._dispatch(). Sleeps for the
// attempt's budget, then asks the orchestrator to check whether that exact
// attempt is still running (cs.DagRun._onTimeoutCheck). Stale checks are
// ignored there.

#DECLARE($budgetSeconds : Integer; $taskName : Text; $attempt : Integer; $orchWorker : Text)

DELAY PROCESS(Current process; $budgetSeconds*60)

CALL WORKER($orchWorker; "_DAG_ORCH_CB"; "timeout"; $taskName; $attempt; Null)
