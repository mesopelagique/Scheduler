//%attributes = {}
// Executes one DAG task attempt. Runs inside a dedicated task worker,
// posted by cs.DagRun._dispatch().
//
//   $payload: {runId; taskName; attempt; delaySeconds; method; context; orchWorker}
//   $action:  Formula object, or Null to run $payload.method via EXECUTE METHOD
//
// Both callbacks go through the orchestrator worker's _DAG_ORCH_CB entry point.
// The "done" callback is ALWAYS sent (Try/Catch), success or failure - that is
// what keeps the orchestrator deadlock-free.

#DECLARE($payload : Object; $action : Object)

If ($payload.delaySeconds > 0)  // retry delay runs here, never in the orchestrator
	DELAY PROCESS(Current process; $payload.delaySeconds*60)
End if

CALL WORKER($payload.orchWorker; "_DAG_ORCH_CB"; "started"; $payload.taskName; $payload.attempt; Null)

var $startMs : Integer := Milliseconds
var $result : Variant
var $errText : Text := ""
var $errorDetails : Object := Null

Try
	If ($action # Null)
		$result := $action.call(Null; $payload.context)
	Else
		EXECUTE METHOD($payload.method; $result; $payload.context)
	End if
Catch
	var $errors : Collection := Last errors
	$errText := "unknown error"
	$errorDetails := {kind: "exception"; errors: []}
	If ($errors # Null)
		If ($errors.length > 0)
			$errText := String($errors[0].message)
		End if
		var $entry : Object
		For each ($entry; $errors)
			$errorDetails.errors.push({message: String($entry.message); code: Num($entry.error)})
		End for each
	End if
End try

var $outcome : Object := {}
$outcome.state := Choose($errText = ""; "success"; "failed")
$outcome.result := $result
$outcome.error := Choose($errText = ""; Null; $errText)
$outcome.durationMs := Milliseconds-$startMs
$outcome.errorDetails := $errorDetails

CALL WORKER($payload.orchWorker; "_DAG_ORCH_CB"; "done"; $payload.taskName; $payload.attempt; $outcome)
