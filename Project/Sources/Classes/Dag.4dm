// Dag - a named directed acyclic graph of tasks (Airflow-like orchestration).
//
// Construction:
//   cs.Dag.new("etl")       -> empty DAG, build it with addTask() (fluent, supports formulas)
//   cs.Dag.new({...})       -> declarative definition (method names only, same shape as JSON)
//
// Declarative / JSON shape:
//   {
//     name: "etl",
//     maxParallel: 4,                 // max tasks running at once, 0 = unlimited
//     allowConcurrentRuns: false,     // scheduler skips overlapping triggers when false
//     params: { env: "prod" },        // default run params (JSON-safe)
//     tasks: [
//       { name: "extract", method: "MY_EXTRACT", retries: 2, retryDelay: 30 },
//       { name: "load", method: "MY_LOAD", dependsOn: ["extract"], timeoutSeconds: 600 },
//       { name: "alert", method: "MY_ALERT", dependsOn: ["load"], triggerRule: "oneFailed" }
//     ]
//   }
//
// Quick start:
//   var $dag := cs.Dag.new("etl")
//   $dag.addTask("extract"; "MY_EXTRACT"; {retries: 2; retryDelay: 30})
//   $dag.addTask("load"; "MY_LOAD").after("extract")
//   var $run := $dag.run({env: "prod"}; Null)
//   $run.wait(600)
//
// run() validates first and returns Null when the definition is invalid
// (errors in This.lastValidation.errors).

property name : Text
property tasks : Collection  // of cs.DagTask
property params : Object  // default run params (JSON-safe)
property maxParallel : Integer  // max tasks running at once, 0 = unlimited
property allowConcurrentRuns : Boolean  // False = scheduler skips overlapping triggers
property historyFolder : Object  // 4D.Folder or Null -> Logs/dag_runs/<name>/
property observerMethod : Text  // optional callback method($eventObj)
property lastValidation : Object  // {success: Boolean; errors: Collection of Text}
property _order : Collection  // of Text - topological order, cached by validate()

Class constructor($config : Variant)

	This.name := ""
	This.tasks := []
	This.params := {}
	This.maxParallel := 0
	This.allowConcurrentRuns := False
	This.historyFolder := Null
	This.observerMethod := ""
	This.lastValidation := Null
	This._order := []

	Case of
		: (Value type($config) = Is text)
			This.name := String($config)
		: (Value type($config) = Is object) & ($config # Null)
			This._fromObject($config)
	End case

	// MARK:-[PUBLIC]

	// Add a task. $action: Text (method name) or Formula object.
	// Returns the cs.DagTask so options can be chained: .after() .retry() .rule() .with()
Function addTask($name : Text; $action : Variant; $options : Object) : cs.DagTask

	var $task : cs.DagTask := cs.DagTask.new($name; $action; $options)
	This.tasks.push($task)
	return $task

	// Find a task by name. Returns Null when absent.
Function task($name : Text) : cs.DagTask

	var $t : cs.DagTask
	For each ($t; This.tasks)
		If ($t.name = $name)
			return $t
		End if
	End for each
	return Null

	// Check the definition. Returns {success: Boolean; errors: Collection of Text}.
	// On success the topological order is cached for run()/inline dispatch priority.
Function validate() : Object

	var $errors : Collection := []
	var $rules : Collection := ["allSuccess"; "allDone"; "oneSuccess"; "oneFailed"; "noneFailed"]

	If (This.name = "")
		$errors.push("dag: name is required")
	End if
	If (This.tasks.length = 0)
		$errors.push("dag: at least one task is required")
	End if

	var $names : Collection := []
	var $task : cs.DagTask
	For each ($task; This.tasks)
		Case of
			: ($task.name = "")
				$errors.push("task: name is required")
			: ($names.indexOf($task.name) >= 0)
				$errors.push("task "+$task.name+": duplicate task name")
			Else
				$names.push($task.name)
		End case
		If (($task.method = "") & ($task.formula = Null))
			$errors.push("task "+$task.name+": a method name or a formula is required")
		End if
		If ($rules.indexOf($task.triggerRule) < 0)
			$errors.push("task "+$task.name+": unknown trigger rule \""+$task.triggerRule+"\"")
		End if
		If (($task.retries < 0) | ($task.retryDelay < 0) | ($task.timeoutSeconds < 0))
			$errors.push("task "+$task.name+": retries, retryDelay and timeoutSeconds must be >= 0")
		End if
	End for each

	For each ($task; This.tasks)
		var $dep : Text
		For each ($dep; $task.dependsOn)
			Case of
				: ($dep = $task.name)
					$errors.push("task "+$task.name+": depends on itself")
				: ($names.indexOf($dep) < 0)
					$errors.push("task "+$task.name+": unknown dependency \""+$dep+"\"")
			End case
		End for each
	End for each

	If ($errors.length = 0)
		var $kahn : Object := This._kahn()
		If ($kahn.leftover.length > 0)
			$errors.push("dag: cycle detected involving: "+$kahn.leftover.join(", "))
		Else
			This._order := $kahn.order
		End if
	End if

	This.lastValidation := {success: ($errors.length = 0); errors: $errors}
	return This.lastValidation

	// Start a run. Returns Null when validation fails (see This.lastValidation).
	// $params: run-time params merged over dag/task params.
	// $options: {mode: "parallel" (default) | "inline"; trigger: "manual" (default) | "schedule"}
	//   "parallel" returns immediately; use the returned cs.DagRun (wait/state/info/result/cancel).
	//   "inline" runs every task sequentially in the current process and blocks until done.
Function run($params : Object; $options : Object) : cs.DagRun

	If (Not(This.validate().success))
		return Null
	End if
	var $run : cs.DagRun := cs.DagRun.new(This; $params; $options)
	$run._start()
	return $run

	// JSON-safe definition (same shape as the constructor object form).
	// Returns Null when a task uses a Formula (formulas cannot be serialized).
Function toObject() : Object

	var $tasks : Collection := []
	var $t : cs.DagTask
	For each ($t; This.tasks)
		If ($t.formula # Null)
			return Null
		End if
		$tasks.push({name: $t.name; method: $t.method; dependsOn: $t.dependsOn.copy(); \
			retries: $t.retries; retryDelay: $t.retryDelay; triggerRule: $t.triggerRule; \
			timeoutSeconds: $t.timeoutSeconds; params: $t.params})
	End for each
	return {name: This.name; maxParallel: This.maxParallel; \
		allowConcurrentRuns: This.allowConcurrentRuns; observerMethod: This.observerMethod; \
		params: This.params; tasks: $tasks}

	// MARK:-[PRIVATE]

Function _fromObject($def : Object)

	This.name := String($def.name)
	This.maxParallel := Num($def.maxParallel)
	This.allowConcurrentRuns := Bool($def.allowConcurrentRuns)
	This.observerMethod := String($def.observerMethod)
	If ($def.params # Null)
		This.params := $def.params
	End if
	If (Value type($def.tasks) = Is collection)
		var $t : Object
		For each ($t; $def.tasks)
			// the task definition object doubles as the options object (dependsOn, retries, ...)
			This.addTask(String($t.name); String($t.method); $t)
		End for each
	End if

	// Kahn's algorithm. Returns {order: Collection of Text; leftover: Collection of Text}.
	// Leftover names are the members of at least one cycle. Declaration order is
	// preserved among tasks whose dependencies are simultaneously satisfied.
Function _kahn() : Object

	var $inDegree : Object := {}
	var $downstream : Object := {}
	var $task : cs.DagTask
	For each ($task; This.tasks)
		$inDegree[$task.name] := $task.dependsOn.length
		$downstream[$task.name] := []
	End for each
	For each ($task; This.tasks)
		var $dep : Text
		For each ($dep; $task.dependsOn)
			$downstream[$dep].push($task.name)
		End for each
	End for each

	var $queue : Collection := []
	For each ($task; This.tasks)
		If ($inDegree[$task.name] = 0)
			$queue.push($task.name)
		End if
	End for each

	var $order : Collection := []
	var $i : Integer := 0
	While ($i < $queue.length)
		var $name : Text := $queue[$i]
		$i := $i+1
		$order.push($name)
		var $next : Text
		For each ($next; $downstream[$name])
			$inDegree[$next] := $inDegree[$next]-1
			If ($inDegree[$next] = 0)
				$queue.push($next)
			End if
		End for each
	End while

	var $leftover : Collection := []
	For each ($task; This.tasks)
		If ($order.indexOf($task.name) < 0)
			$leftover.push($task.name)
		End if
	End for each
	return {order: $order; leftover: $leftover}
