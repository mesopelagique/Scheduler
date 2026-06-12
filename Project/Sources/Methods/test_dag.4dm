//%attributes = {}
// Tests for cs.Dag / cs.DagTask - definition, validation, topological order.
// Pure: no processes, no workers.

// ─────────────────────────────────────────────────────────────────────────────
// 1.  Fluent construction + defaults
// ─────────────────────────────────────────────────────────────────────────────

var $dag : cs.Dag := cs.Dag.new("etl")
$dag.addTask("extract_a"; "ETL_A"; {retries: 2; retryDelay: 30})
$dag.addTask("extract_b"; "ETL_B")
$dag.addTask("transform"; "ETL_T").after(["extract_a"; "extract_b"])
$dag.addTask("load"; "ETL_L").after("transform").retry(1; 5)
$dag.addTask("alert"; "ETL_AL").after(["transform"; "load"]).rule("oneFailed")

ASSERT($dag.tasks.length = 5; "fluent: 5 tasks")
ASSERT($dag.task("transform").dependsOn.length = 2; "fluent: after() collection")
ASSERT($dag.task("extract_b").retries = 0; "default: retries 0")
ASSERT($dag.task("extract_b").triggerRule = "allSuccess"; "default: allSuccess rule")
ASSERT($dag.task("extract_a").retries = 2; "options: retries")
ASSERT($dag.task("extract_a").retryDelay = 30; "options: retryDelay")
ASSERT($dag.task("load").retries = 1; "fluent: retry() count")
ASSERT($dag.task("load").retryDelay = 5; "fluent: retry() delay")
ASSERT($dag.task("alert").triggerRule = "oneFailed"; "fluent: rule()")
ASSERT($dag.task("nope") = Null; "task(): Null when absent")

var $v : Object := $dag.validate()
ASSERT($v.success; "etl dag must validate: "+$v.errors.join(" | "))

// ─────────────────────────────────────────────────────────────────────────────
// 2.  Topological order respects every edge
// ─────────────────────────────────────────────────────────────────────────────

var $order : Collection := $dag._order
ASSERT($order.length = 5; "topo: every task ordered")
var $t : cs.DagTask
For each ($t; $dag.tasks)
	var $dep : Text
	For each ($dep; $t.dependsOn)
		ASSERT($order.indexOf($dep) < $order.indexOf($t.name); \
			"topo: "+$dep+" must come before "+$t.name)
	End for each
End for each

// ─────────────────────────────────────────────────────────────────────────────
// 3.  Declarative constructor + toObject() round-trip
// ─────────────────────────────────────────────────────────────────────────────

var $def : Object := $dag.toObject()
ASSERT($def # Null; "toObject: method-only dag serializes")
ASSERT($def.tasks.length = 5; "toObject: every task exported")

var $dag2 : cs.Dag := cs.Dag.new($def)
ASSERT($dag2.validate().success; "declarative: parsed dag must validate")
ASSERT($dag2.name = "etl"; "declarative: name")
ASSERT($dag2.task("transform").dependsOn.length = 2; "declarative: dependsOn")
ASSERT($dag2.task("extract_a").retries = 2; "declarative: retries")
ASSERT(JSON Stringify($dag2.toObject()) = JSON Stringify($def); "toObject: round-trip is stable")

var $dagF : cs.Dag := cs.Dag.new("withformula")
$dagF.addTask("x"; Formula(True); Null)
ASSERT($dagF.toObject() = Null; "toObject: Null when a task uses a Formula")

// ─────────────────────────────────────────────────────────────────────────────
// 4.  Validation errors
// ─────────────────────────────────────────────────────────────────────────────

var $bad : cs.Dag
var $msg : Text

$bad := cs.Dag.new("")
ASSERT(Not($bad.validate().success); "invalid: empty dag")
$msg := $bad.lastValidation.errors.join(" | ")
ASSERT(Position("name is required"; $msg) > 0; "invalid: missing name reported")
ASSERT(Position("at least one task"; $msg) > 0; "invalid: no tasks reported")

$bad := cs.Dag.new("dup")
$bad.addTask("a"; "M"; Null)
$bad.addTask("a"; "M"; Null)
ASSERT(Not($bad.validate().success); "invalid: duplicate task name")
ASSERT(Position("duplicate"; $bad.lastValidation.errors.join(" | ")) > 0; "duplicate reported")

$bad := cs.Dag.new("unknowndep")
$bad.addTask("a"; "M"; {dependsOn: "ghost"})
ASSERT(Not($bad.validate().success); "invalid: unknown dependency")
ASSERT(Position("unknown dependency"; $bad.lastValidation.errors.join(" | ")) > 0; "unknown dep reported")

$bad := cs.Dag.new("selfdep")
$bad.addTask("a"; "M"; {dependsOn: "a"})
ASSERT(Not($bad.validate().success); "invalid: self dependency")
ASSERT(Position("depends on itself"; $bad.lastValidation.errors.join(" | ")) > 0; "self dep reported")

$bad := cs.Dag.new("badrule")
$bad.addTask("a"; "M"; {triggerRule: "whenever"})
ASSERT(Not($bad.validate().success); "invalid: unknown trigger rule")

$bad := cs.Dag.new("noaction")
$bad.addTask("a"; ""; Null)
ASSERT(Not($bad.validate().success); "invalid: task without method or formula")

$bad := cs.Dag.new("negative")
$bad.addTask("a"; "M"; {retries: -1})
ASSERT(Not($bad.validate().success); "invalid: negative retries")

// ─────────────────────────────────────────────────────────────────────────────
// 5.  Cycle detection (Kahn)
// ─────────────────────────────────────────────────────────────────────────────

$bad := cs.Dag.new("cycle2")
$bad.addTask("n1"; "M"; {dependsOn: "n2"})
$bad.addTask("n2"; "M"; {dependsOn: "n1"})
ASSERT(Not($bad.validate().success); "invalid: 2-node cycle")
$msg := $bad.lastValidation.errors.join(" | ")
ASSERT(Position("cycle"; $msg) > 0; "cycle reported")
ASSERT(Position("n1"; $msg) > 0; "cycle names member n1")
ASSERT(Position("n2"; $msg) > 0; "cycle names member n2")

$bad := cs.Dag.new("cycle3")
$bad.addTask("root"; "M"; Null)
$bad.addTask("p1"; "M"; {dependsOn: ["root"; "p3"]})
$bad.addTask("p2"; "M"; {dependsOn: "p1"})
$bad.addTask("p3"; "M"; {dependsOn: "p2"})
ASSERT(Not($bad.validate().success); "invalid: 3-node cycle")
$msg := $bad.lastValidation.errors.join(" | ")
ASSERT(Position("p1"; $msg) > 0; "3-cycle names p1")
ASSERT(Position("p2"; $msg) > 0; "3-cycle names p2")
ASSERT(Position("p3"; $msg) > 0; "3-cycle names p3")
ASSERT(Position("root"; $msg) = 0; "3-cycle: acyclic root not blamed")

// ALERT("Dag definition tests passed!")
