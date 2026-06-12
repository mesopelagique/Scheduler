// Scheduler - runs multiple named tasks on their own schedule.
//
// Tasks come from two sources (both can coexist):
//   1. A JSON file (schedule.json) re-read only when its size or date changes.
//   2. Programmatic tasks added via addTask() — support Formula objects.
//
// ── Missed-window handling ───────────────────────────────────────────────────
// Each task stores the expected next-run timestamp.  On every tick(), if
// "now >= expected", the task fires regardless of how late the check arrived,
// then the expected timestamp advances.  Starting the loop does NOT back-fire
// tasks whose time already passed today; they wait for the next occurrence.
//
// ── schedule.json shape ─────────────────────────────────────────────────────
//   { "tasks": [
//       { "name": "DailySync", "enabled": true, "persistent": true,
//         "method": "MY_4D_METHOD",
//         "schedule": { "frequency": "Daily", "daily": { "hour": "08:00:00" } }
//       },
//       { "name": "Hourly", "enabled": true, "method": "MY_HOURLY",
//         "schedule": "0 * * * *" }
//     ],
//     "dags": [
//       { "name": "etl", "enabled": true, "schedule": "0 2 * * *",
//         "dag": { "tasks": [ ... ] } },            <- inline cs.Dag definition
//       { "name": "sync", "enabled": true, "schedule": "0 6 * * *",
//         "dagFile": "dags/sync.json" }             <- relative to this file's folder
//   ] }
//   A scheduled DAG fires dag.run() (non-blocking). While a run is still going,
//   new occurrences are skipped unless the dag sets allowConcurrentRuns: true.
//   Invalid DAG definitions are skipped (errors stay in dag.lastValidation).
//
// ── Task execution ───────────────────────────────────────────────────────────
//   persistent: true  → CALL WORKER(task.name; task.method)
//                        The named worker persists between runs.
//   persistent: false → New process(task.method; 0; uniqueName)
//                        A fresh temporary process each time.
//   formula tasks (addTask only) → formula.call() in the current process.
//
// ── Quick start ──────────────────────────────────────────────────────────────
//   cs.Scheduler.new(Folder(fk resources folder).file("schedule.json")).start()
//
//   Or with an in-process formula (blocks — wrap in your own New process):
//   var $s := cs.Scheduler.new(Null)
//   $s.addTask("ping"; cs.Schedule.new("* * * * *"); Formula(MY_METHOD); False)
//   $s.runLoop()

property file : Object  // 4D.File or Null
property checkInterval : Integer  // max seconds between ticks (default 60)
property _tasks : Collection  // file-sourced tasks
property _extraTasks : Collection  // programmatic tasks (formula or method)
property _fileModKey : Text  // "<date>_<size>" — changes when file changes

Class constructor($file : Object)
	
	This:C1470.file:=$file
	This:C1470.checkInterval:=60
	This:C1470._tasks:=[]
	This:C1470._extraTasks:=[]
	This:C1470._fileModKey:=""
	This:C1470._reload()
	
	// MARK:-[PUBLIC]
	
	// Add a task from code. $action: Text (method name) or Formula object.
	// Formula tasks run in the same process as tick(); method tasks use a worker or new process.
Function addTask($name : Text; $schedule : cs:C1710.Schedule; $action : Variant; $persistent : Boolean)
	
	var $r : Object:=$schedule.nextRun()
	var $task : Object:={name: $name; schedule: $schedule; persistent: $persistent; \
		_nextDate: $r.date; _nextTime: Num:C11($r.time)}
	
	Case of 
		: (Value type:C1509($action)=Is text:K8:3)
			$task.method:=String:C10($action)
		: (Value type:C1509($action)=Is object:K8:27)  // Formula
			$task.formula:=$action
	End case 
	
	This:C1470._extraTasks.push($task)
	
	// Schedule a DAG from code: fires $dag.run($params; {trigger: "schedule"}) on
	// every occurrence (non-blocking). DAGs with Formula tasks follow the same
	// rule as formula tasks: use runLoop(), not start().
Function addDag($dag : cs:C1710.Dag; $schedule : cs:C1710.Schedule; $params : Object)
	
	var $r : Object:=$schedule.nextRun()
	var $task : Object:={name: $dag.name; schedule: $schedule; dag: $dag; params: $params; \
		lastRun: Null:C1517; _nextDate: $r.date; _nextTime: Num:C11($r.time)}
	This:C1470._extraTasks.push($task)
	
	// Check all tasks, run overdue ones.
	// Returns seconds until the nearest upcoming task (useful for smart sleep).
Function tick() : Integer
	
	This:C1470._reload()
	
	var $now : Date:=Current date:C33
	var $nowSecs : Integer:=Num:C11(Current time:C178)
	var $minDelay : Integer:=This:C1470.checkInterval
	
	var $task : Object
	For each ($task; This:C1470._tasks)
		$minDelay:=This:C1470._checkTask($task; $now; $nowSecs; $minDelay)
	End for each 
	For each ($task; This:C1470._extraTasks)
		$minDelay:=This:C1470._checkTask($task; $now; $nowSecs; $minDelay)
	End for each 
	
	return $minDelay
	
	// Launch tick loop in a separate New process (file tasks only, no formulas).
	// Config is passed through Storage so the loop process can read it.
Function start()
	
	Use (Storage:C1525)
		If (Storage:C1525.__scheduler__=Null:C1517)
			Storage:C1525.__scheduler__:=New shared object:C1526()
		End if 
		Use (Storage:C1525.__scheduler__)
			Storage:C1525.__scheduler__.filePath:=Choose:C955(This:C1470.file#Null:C1517; This:C1470.file.path; "")
			Storage:C1525.__scheduler__.checkInterval:=This:C1470.checkInterval
		End use 
	End use 
	
	var $p:=New process:C317("_SCHEDULER_LOOP"; 0; "Scheduler")
	
	// Run the tick loop in the current process. Blocks indefinitely.
	// Required when tasks use Formula objects (formulas are process-local).
Function runLoop()
	
	While (True:C214)
		var $next : Integer:=This:C1470.tick()
		$next:=Choose:C955($next>This:C1470.checkInterval; This:C1470.checkInterval; $next)
		$next:=Choose:C955($next<1; 1; $next)
		DELAY PROCESS:C323(Current process:C322; $next*60)  // 60 ticks per second
	End while 
	
	// MARK:-[PRIVATE]
	
Function _checkTask($task : Object; $now : Date; $nowSecs : Integer; $minDelay : Integer) : Integer
	
	var $overdue : Boolean:=($task._nextDate<$now) | \
		(($task._nextDate=$now) & ($task._nextTime<=$nowSecs))
	
	If ($overdue)
		This:C1470._runTask($task)
		var $r : Object:=$task.schedule.nextRun()
		$task._nextDate:=$r.date
		$task._nextTime:=Num:C11($r.time)
	End if 
	
	var $delay : Integer:=(($task._nextDate-$now)*86400)+($task._nextTime-$nowSecs)
	return Choose:C955(($delay>0) & ($delay<$minDelay); $delay; $minDelay)
	
Function _reload()
	
	If (This:C1470.file=Null:C1517) || (Not:C34(This:C1470.file.exists))
		return 
	End if 
	
	var $key : Text:=String:C10(This:C1470.file.modificationDate)+"_"+String:C10(This:C1470.file.size)
	If ($key=This:C1470._fileModKey)
		return 
	End if 
	This:C1470._fileModKey:=$key
	
	var $config : Object:=JSON Parse:C1218(This:C1470.file.getText("UTF-8"))
	If ($config=Null:C1517)
		return 
	End if 
	
	var $kept : Collection:=[]
	var $def : Object
	If (Value type:C1509($config.tasks)=Is collection:K8:32)
		For each ($def; $config.tasks)
			If (Bool:C1537($def.enabled)=False:C215)
				continue
			End if 
			var $sched : cs:C1710.Schedule:=cs:C1710.Schedule.new($def.schedule)
			var $task : Object:={name: String:C10($def.name); schedule: $sched; \
				method: String:C10($def.method); persistent: Bool:C1537($def.persistent)}
			var $existing : Object:=This:C1470._findTask(String:C10($def.name))
			If ($existing#Null:C1517)
				// Preserve the already-computed next-run so a file reload doesn't reset the clock.
				$task._nextDate:=$existing._nextDate
				$task._nextTime:=$existing._nextTime
			Else 
				var $r : Object:=$sched.nextRun()
				$task._nextDate:=$r.date
				$task._nextTime:=Num:C11($r.time)
			End if 
			$kept.push($task)
		End for each 
	End if 
	
	If (Value type:C1509($config.dags)=Is collection:K8:32)
		For each ($def; $config.dags)
			If (Bool:C1537($def.enabled)=False:C215)
				continue
			End if 
			// inline "dag" definition, or "dagFile" relative to this file's folder
			var $dagDef : Object:=$def.dag
			If (($dagDef=Null:C1517) & (String:C10($def.dagFile)#""))
				var $dagFile : 4D:C1709.File:=This:C1470.file.parent.file(String:C10($def.dagFile))
				If ($dagFile.exists)
					$dagDef:=JSON Parse:C1218($dagFile.getText("UTF-8"))
				End if 
			End if 
			If ($dagDef=Null:C1517)
				continue
			End if 
			If (String:C10($dagDef.name)="")
				$dagDef.name:=String:C10($def.name)
			End if 
			var $dagObj : cs:C1710.Dag:=cs:C1710.Dag.new($dagDef)
			If (Not:C34($dagObj.validate().success))
				continue  // invalid DAGs never break the loop
			End if 
			var $dagSched : cs:C1710.Schedule:=cs:C1710.Schedule.new($def.schedule)
			var $dagTask : Object:={name: String:C10($def.name); schedule: $dagSched; \
				dag: $dagObj; params: $def.params; lastRun: Null:C1517}
			var $dagExisting : Object:=This:C1470._findTask(String:C10($def.name))
			If ($dagExisting#Null:C1517)
				$dagTask._nextDate:=$dagExisting._nextDate
				$dagTask._nextTime:=$dagExisting._nextTime
				If ($dagExisting.lastRun#Null:C1517)
					$dagTask.lastRun:=$dagExisting.lastRun  // keep overlap detection across reloads
				End if 
			Else 
				var $dagNext : Object:=$dagSched.nextRun()
				$dagTask._nextDate:=$dagNext.date
				$dagTask._nextTime:=Num:C11($dagNext.time)
			End if 
			$kept.push($dagTask)
		End for each 
	End if 
	
	This:C1470._tasks:=$kept
	
Function _findTask($name : Text) : Object
	
	var $t : Object
	For each ($t; This:C1470._tasks)
		If ($t.name=$name)
			return $t
		End if 
	End for each 
	return Null:C1517
	
Function _runTask($task : Object)
	
	If ($task.dag#Null:C1517)
		// skip this occurrence while the previous run is still going
		If (Not:C34($task.dag.allowConcurrentRuns))
			If ($task.lastRun#Null:C1517)
				If (Not:C34($task.lastRun.isFinished()))
					return 
				End if 
			End if 
		End if 
		$task.lastRun:=$task.dag.run($task.params; {trigger: "schedule"})
		return 
	End if 
	
	If ($task.formula#Null:C1517)
		$task.formula.call()
		return 
	End if 
	
	var $method : Text:=String:C10($task.method)
	If ($method="")
		return 
	End if 
	
	If (Bool:C1537($task.persistent))
		CALL WORKER:C1389($task.name; $method)
	Else 
		var $p:=New process:C317($method; 0; $task.name+"_"+String:C10(Milliseconds:C459))
	End if 
	