package xplat.flow.nodes

import io.circe.Json
import xplat.flow.model._

/** What the nodes of shared state are (`vars.*`, `kv.*`, `lock.*`); they run on the JVM, with the plugin `state`. */
object StateDescriptors {

  val VarsCategory: String = "State/Run variables"
  val KvCategory: String = "State/Key-value"
  val LockCategory: String = "State/Locks"

  val Value: String = "value"
  val Found: String = "found"
  val Missing: String = "missing"
  val Exists: String = "exists"
  val Acquired: String = "acquired"
  val Busy: String = "busy"

  def text(json: Json, field: String): Option[String] = json.hcursor.get[String](field).toOption.filter(_.trim.nonEmpty)

  def duration(json: Json, field: String): Either[String, Option[Long]] =
    text(json, field).fold[Either[String, Option[Long]]](Right(None))(t => CronNode.duration(t).map(Some(_)).left.map(e => s"$field: $e"))

  private def textReads(json: Json, fields: String*): List[StateRead] =
    fields.toList.flatMap(text(json, _)).flatMap(Template.textReads).map(StateRead(_, DataType.AnyJson))

  private def valueReads(json: Json): List[StateRead] =
    json.hcursor.downField("value").focus.toList.flatMap(Template.reads).map(StateRead(_, DataType.AnyJson))

  private def problems(json: Json, required: List[String], durations: List[String], templates: List[String]): List[String] =
    required.filterNot(text(json, _).isDefined).map(f => s"give $f") ++
      durations.flatMap(d => duration(json, d).left.toOption) ++
      templates.flatMap(text(json, _)).flatMap(Template.textProblems) ++
      json.hcursor.downField("value").focus.toList.flatMap(Template.problems)

  private val name = ConfigSchema.Field("name", DataType.Str, description = Some("Name of the variable of the run"))
  private val key = ConfigSchema.Field("key", DataType.Str, description = Some("The key, such as order:${state.order.id}"))
  private val value = ConfigSchema.Field("value", DataType.AnyJson, description = Some("The value: JSON with ${state...} references"))
  private val by = ConfigSchema.Field("by", DataType.Num, required = false, default = Some(Json.fromInt(1)), description = Some("How much to add"))
  private val ttl = ConfigSchema.Field("ttl", DataType.Str, required = false, description = Some("Time to live, such as 10m; forever if empty"))
  private def out(port: String, writes: Boolean) = Port(port, writes = Some(if (writes) List(Value) else Nil))
  private val valueOut = (_: Json) => List(OutputDecl(Value, StatePath(List(Value)), DataType.AnyJson))

  private def node(kind: String, category: String, label: String, description: String, fields: List[ConfigSchema.Field], ports: List[Port], outputs: Boolean, required: List[String], durations: List[String] = Nil): NodeDescriptor =
    NodeDescriptor(
      kind = kind,
      category = category,
      label = label,
      description = description,
      config = ConfigSchema(fields),
      sideEffects = if (category == VarsCategory) SideEffects.Pure else SideEffects.Write,
      ports = _ => ports,
      defaultOutputs = if (outputs) valueOut else _ => Nil,
      reads = json => textReads(json, "key") ++ valueReads(json),
      checkParams = json => problems(json, required, durations, List("key"))
    )

  val varsGet: NodeDescriptor = node("vars.get", VarsCategory, "Get variable", "Reads a variable of the run, which another node set: found (with its value) or missing.", List(name), List(out(Found, true), out(Missing, false)), outputs = true, List("name"))
  val varsSet: NodeDescriptor = node("vars.set", VarsCategory, "Set variable", "Sets a variable of the run, which the nodes after it read without going through the state. It lives while the run does, in memory.", List(name, value), List(Port(Port.Out)), outputs = false, List("name"))
  val varsIncr: NodeDescriptor = node("vars.incr", VarsCategory, "Increment variable", "Adds to a number variable of the run (0 if it is not set) and writes the new value.", List(name, by), List(Port(Port.Out)), outputs = true, List("name"))

  val kvGet: NodeDescriptor = node("kv.get", KvCategory, "Get key", "Reads a key shared by every run: found (with its value) or missing. A cache, or what another run left.", List(key), List(out(Found, true), out(Missing, false)), outputs = true, List("key"))
  val kvSet: NodeDescriptor = NodeDescriptor(
    kind = "kv.set",
    category = KvCategory,
    label = "Set key",
    description = "Sets a key shared by every run, with a time to live. With onlyIfAbsent it goes through exists if it was there: to do something once per key (idempotency).",
    config = ConfigSchema(List(key, value, ttl, ConfigSchema.Field("onlyIfAbsent", DataType.Bool, required = false, default = Some(Json.False), description = Some("Do not replace a value that is there")))),
    sideEffects = SideEffects.Write,
    ports = json => if (json.hcursor.get[Boolean]("onlyIfAbsent").contains(true)) List(Port(Port.Out), Port(Exists)) else List(Port(Port.Out)),
    reads = json => textReads(json, "key") ++ valueReads(json),
    checkParams = json => problems(json, List("key"), List("ttl"), List("key"))
  )
  val kvIncr: NodeDescriptor = node("kv.incr", KvCategory, "Increment key", "Adds to a number shared by every run (0 if it is not there) and writes the new value: counters, rate limits.", List(key, by, ttl), List(Port(Port.Out)), outputs = true, List("key"), List("ttl"))
  val kvDelete: NodeDescriptor = node("kv.delete", KvCategory, "Delete key", "Removes a key shared by every run.", List(key), List(Port(Port.Out)), outputs = false, List("key"))

  val lockAcquire: NodeDescriptor = node(
    "lock.acquire",
    LockCategory,
    "Acquire lock",
    "Takes a lock by key for this instance, so another one does not work on the same thing at once: acquired, or busy if another has it after waiting. The lease frees it if the instance never releases it.",
    List(
      key,
      ConfigSchema.Field("lease", DataType.Str, required = false, default = Some(Json.fromString("5m")), description = Some("How long it is held at most, such as 5m")),
      ConfigSchema.Field("wait", DataType.Str, required = false, description = Some("How long to wait for it, such as 30s; not at all if empty"))
    ),
    List(Port(Acquired), Port(Busy)),
    outputs = false,
    List("key"),
    List("lease", "wait")
  )
  val lockRelease: NodeDescriptor = node("lock.release", LockCategory, "Release lock", "Frees a lock that this instance took.", List(key), List(Port(Port.Out)), outputs = false, List("key"))

  val all: List[NodeDescriptor] = List(varsGet, varsSet, varsIncr, kvGet, kvSet, kvIncr, kvDelete, lockAcquire, lockRelease)
}
