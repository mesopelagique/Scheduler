// DagTask - one node of a cs.Dag: an action plus dependencies and run options.
//
// Construction (usually via cs.Dag.addTask()):
//   cs.DagTask.new(name; "METHOD_NAME"; {options})
//   cs.DagTask.new(name; Formula(...); {options})
//
// Options object shape (all keys optional):
//   {
//     dependsOn: Text | Collection of Text,   // upstream task names
//     retries: Integer,                       // extra attempts after a failure (default 0)
//     retryDelay: Integer,                    // seconds between attempts (default 0)
//     triggerRule: Text,                      // see below (default "allSuccess")
//     timeoutSeconds: Integer,                // per-attempt timeout, 0 = none (default 0)
//     params: Object                          // task params, merged over dag params
//   }
//
// Trigger rules: "allSuccess" | "allDone" | "oneSuccess" | "oneFailed" | "noneFailed"
//
// Fluent helpers (all return This for chaining):
//   $dag.addTask("load"; "MY_LOAD").after("transform").retry(2; 30).rule("allSuccess")

property name : Text
property method : Text  // method name ("" when a formula is used)
property formula : Object  // Formula object (Null when a method is used) - code-authored only
property dependsOn : Collection  // of Text - upstream task names
property retries : Integer  // extra attempts after a failure
property retryDelay : Integer  // seconds between attempts
property triggerRule : Text
property timeoutSeconds : Integer  // per-attempt timeout, 0 = none
property params : Object  // task params, merged over dag params

Class constructor($name : Text; $action : Variant; $options : Object)

	This.name := String($name)
	This.method := ""
	This.formula := Null
	This.dependsOn := []
	This.retries := 0
	This.retryDelay := 0
	This.triggerRule := "allSuccess"
	This.timeoutSeconds := 0
	This.params := {}

	Case of
		: (Value type($action) = Is text)
			This.method := String($action)
		: (Value type($action) = Is object) & ($action # Null)  // Formula
			This.formula := $action
	End case

	If ($options # Null)
		If ($options.dependsOn # Null)
			This.after($options.dependsOn)
		End if
		This.retries := Num($options.retries)
		This.retryDelay := Num($options.retryDelay)
		This.timeoutSeconds := Num($options.timeoutSeconds)
		If (String($options.triggerRule) # "")
			This.triggerRule := String($options.triggerRule)
		End if
		If ($options.params # Null)
			This.params := $options.params
		End if
	End if

	// MARK:-[PUBLIC]

	// Declare upstream dependencies. $names: Text or Collection of Text.
Function after($names : Variant) : cs.DagTask

	Case of
		: (Value type($names) = Is text)
			This.dependsOn.push(String($names))
		: (Value type($names) = Is collection)
			var $name : Variant
			For each ($name; $names)
				This.dependsOn.push(String($name))
			End for each
	End case
	return This

	// Allow $count extra attempts after a failure, waiting $delaySeconds between attempts.
Function retry($count : Integer; $delaySeconds : Integer) : cs.DagTask

	This.retries := $count
	This.retryDelay := $delaySeconds
	return This

	// Set the trigger rule deciding when the task runs based on upstream outcomes.
Function rule($triggerRule : Text) : cs.DagTask

	This.triggerRule := String($triggerRule)
	return This

	// Set task-level params (merged over dag params, under run-time params).
Function with($params : Object) : cs.DagTask

	If ($params # Null)
		This.params := $params
	End if
	return This
