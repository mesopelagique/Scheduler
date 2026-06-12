//%attributes = {}
// Generic param-driven task used by the DAG tests. Receives the run context
// as $1 and reacts to context params:
//   sleepMs:   Integer - sleep that long before returning
//   failKey:   Text    - increment Storage.__dagtest__[failKey] on every attempt...
//   failUntil: Integer - ...and throw while the counter is below this value
// Returns timing info so tests can prove parallelism: {start; end; attempt; task}

#DECLARE($ctx : Object) : Object

var $p : Object := $ctx.params
var $startMs : Integer := Milliseconds

If (Num($p.sleepMs) > 0)
	DELAY PROCESS(Current process; (Num($p.sleepMs)*60)/1000)
End if

If (String($p.failKey) # "")
	var $count : Integer
	Use (Storage)
		If (Storage.__dagtest__ = Null)
			Storage.__dagtest__ := New shared object
		End if
	End use
	Use (Storage.__dagtest__)
		Storage.__dagtest__[String($p.failKey)] := Num(Storage.__dagtest__[String($p.failKey)])+1
		$count := Num(Storage.__dagtest__[String($p.failKey)])
	End use
	If ($count < Num($p.failUntil))
		throw(50000; "intentional failure #"+String($count))
	End if
End if

return {start: $startMs; end: Milliseconds; attempt: Num($ctx.run.attempt); task: String($ctx.task.name)}
