package xplat.flow.model

import io.circe.{Decoder, Encoder, Json}

/** What a node returns when it finishes.
  *
  * @param values
  *   what it writes in the state, by the name of its [[OutputDecl]]. The engine puts each one at its target and checks
  *   its type.
  * @param port
  *   the port the execution goes on through.
  * @param memory
  *   the new memory of the node, if it changes.
  * @param error
  *   why it failed, when it did. A node that fails leaves through [[Port.Error]].
  * @param info
  *   facts about this run that are not state, for the audit trail (a node that starts another flow says which instance).
  * @param suspendUntil
  *   the answer is held until this time (milliseconds since the epoch): the node stays running, the wait is recorded, and when the
  *   time comes the engine finishes it with `values`, `port`, `memory` and `info`, without running it again. It survives a restart.
  *   A time that is not in the future makes no wait.
  * @param signal
  *   the node waits for the signal with this name, sent to its instance from outside (see `FlowEngine.signal`): when it comes,
  *   the node finishes through [[NodeOutput.SignalPort]] with the payload of the signal as [[NodeOutput.SignalValue]]. With a
  *   `suspendUntil` too, that is its timeout: if the time comes first, it finishes with this answer.
  */
final case class NodeOutput(
    values: Map[String, Json] = Map.empty,
    port: String = Port.Out,
    memory: Option[Json] = None,
    error: Option[String] = None,
    info: Map[String, Json] = Map.empty,
    suspendUntil: Option[Long] = None,
    signal: Option[String] = None
) {
  def failed: Boolean = error.isDefined
}

object NodeOutput {

  /** The port and the value of a node that receives the signal it was waiting for. */
  val SignalPort: String = "event"
  val SignalValue: String = "event"

  /** Waits for the signal `name`; at `timeoutAt`, if it has not come, it finishes through `timeoutPort`. */
  def awaitSignal(name: String, timeoutAt: Option[Long], timeoutPort: String, info: Map[String, Json] = Map.empty): NodeOutput =
    NodeOutput(port = timeoutPort, info = info, suspendUntil = timeoutAt, signal = Some(name))

  def ok(values: Map[String, Json] = Map.empty): NodeOutput = NodeOutput(values)

  /** Finishes without writing anything, through `port`. */
  def via(port: String): NodeOutput = NodeOutput(port = port)

  def failed(reason: String): NodeOutput = NodeOutput(port = Port.Error, error = Some(reason))

  /** Waits until `time`, and then goes on through `out`. */
  def waitUntil(time: Long, info: Map[String, Json] = Map.empty): NodeOutput = NodeOutput(info = info, suspendUntil = Some(time))

  implicit val encoder: Encoder[NodeOutput] =
    Encoder
      .forProduct7("values", "port", "memory", "error", "info", "suspendUntil", "signal")((o: NodeOutput) => (o.values, o.port, o.memory, o.error, o.info, o.suspendUntil, o.signal))
      .mapJsonObject(_.filter { case (_, v) => !v.isNull })

  implicit val decoder: Decoder[NodeOutput] = Decoder.instance { c =>
    for {
      values <- c.getOrElse[Map[String, Json]]("values")(Map.empty)
      port <- c.getOrElse[String]("port")(Port.Out)
      memory <- c.get[Option[Json]]("memory")
      error <- c.get[Option[String]]("error")
      info <- c.getOrElse[Map[String, Json]]("info")(Map.empty)
      suspendUntil <- c.get[Option[Long]]("suspendUntil")
      signal <- c.get[Option[String]]("signal")
    } yield NodeOutput(values, port, memory, error, info, suspendUntil, signal)
  }
}
