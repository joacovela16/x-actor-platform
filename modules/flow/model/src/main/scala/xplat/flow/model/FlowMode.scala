package xplat.flow.model

import io.circe.{Decoder, DecodingFailure, Encoder}

/** How the instances of a flow live. It is not chosen: a flow with a node that is the way in of a request (one whose
  * [[Durability]] is `Ephemeral`, such as `core.http-in`) is ephemeral, and any other is durable (see [[FlowMode.of]]).
  *
  *   - [[FlowMode.Durable]]: each run is an instance with its events in the journal; it survives a restart, it can wait (timers,
  *     streams) and its audit is complete. What the flows have always been.
  *   - [[FlowMode.Ephemeral]]: a run lives only while the request that started it (a `core.http-in` node) is answered. Its state is
  *     kept in memory and thrown away at the end: nothing goes to the journal or to the audit. It is the way in to the system:
  *     authenticating, loading the user, its permissions... and then calling a durable flow with what the latter needs.
  */
sealed trait FlowMode

object FlowMode {
  case object Durable extends FlowMode
  case object Ephemeral extends FlowMode

  /** The mode of `flow`, by its nodes. */
  def of(flow: FlowDef, catalog: NodeCatalog): FlowMode =
    if (flow.nodes.exists(n => catalog.get(n.kind).exists(_.durability == Durability.Ephemeral))) Ephemeral else Durable

  def isEphemeral(flow: FlowDef, catalog: NodeCatalog): Boolean = of(flow, catalog) == Ephemeral

  implicit val encoder: Encoder[FlowMode] = Encoder.encodeString.contramap {
    case Durable   => "durable"
    case Ephemeral => "ephemeral"
  }
  implicit val decoder: Decoder[FlowMode] = Decoder.instance { c =>
    c.as[String].flatMap {
      case "durable"   => Right(Durable)
      case "ephemeral" => Right(Ephemeral)
      case other       => Left(DecodingFailure(s"unknown mode '$other'", c.history))
    }
  }
}
