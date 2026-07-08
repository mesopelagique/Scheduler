//%attributes = {}
// Background loop launched by cs.Scheduler.start().
// Reads config from Storage.__scheduler__ (written by start()).
// Keeps running until the process is killed or the application quits.

var $cfg : Object := Storage.__scheduler__

var $s : cs.Scheduler
If ($cfg # Null) & (String($cfg.filePath) # "")
	$s := cs.Scheduler.new(File($cfg.filePath))
Else
	$s := cs.Scheduler.new(Null)
End if

$s.checkInterval := Choose($cfg # Null; Num($cfg.checkInterval); 60)
$s.strictOverlapLock := Choose($cfg # Null; Bool($cfg.strictOverlapLock); False)
$s.recoveryEnabled := Choose($cfg # Null; Bool($cfg.recoveryEnabled); False)
$s.recoveryMode := Choose($cfg # Null; String($cfg.recoveryMode); "failRunning")

While (True)

	var $next : Integer := $s.tick()
	$next := Choose($next > $s.checkInterval; $s.checkInterval; $next)
	$next := Choose($next < 1; 1; $next)

	// DELAY PROCESS uses ticks: 60 ticks = 1 second
	DELAY PROCESS(Current process; $next * 60)

End while
