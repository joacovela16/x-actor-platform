package xplat.flow.model

import io.circe.{Decoder, DecodingFailure, Encoder}

/** In which [[FlowMode]] a kind of node can run. */
sealed trait Durability

object Durability {

  /** In both: it needs nothing that outlives the run. Most nodes. */
  case object Any extends Durability

  /** Only in a durable flow: it waits (a timer) or keeps what has to outlive a restart (the checkpoints of a stream). */
  case object Durable extends Durability

  /** Only in an ephemeral flow: it is the way in of a request (`core.http-in`). */
  case object Ephemeral extends Durability

  implicit val encoder: Encoder[Durability] = Encoder.encodeString.contramap {
    case Any       => "any"
    case Durable   => "durable"
    case Ephemeral => "ephemeral"
  }
  implicit val decoder: Decoder[Durability] = Decoder.instance { c =>
    c.as[String].flatMap {
      case "any"       => Right(Any)
      case "durable"   => Right(Durable)
      case "ephemeral" => Right(Ephemeral)
      case other       => Left(DecodingFailure(s"unknown durability '$other'", c.history))
    }
  }
}
