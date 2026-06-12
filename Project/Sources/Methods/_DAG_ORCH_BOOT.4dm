//%attributes = {}
// Bootstraps a DAG orchestrator worker. CALL WORKER copies object parameters
// between processes, so the cs.DagRun arriving here is this worker's private
// copy - the single authoritative instance for the whole run. It is kept in a
// process variable so every later callback (_DAG_ORCH_CB) mutates the same
// instance instead of yet another copy. Shared members (_shared, _signal)
// survive the copy by reference, which is how other processes observe the run.

#DECLARE($run : Object)  // cs.DagRun

var __dagRun__ : Object
__dagRun__ := $run

$run._orchestrate()
