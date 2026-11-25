package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.{Decoder, Json}
import xplat.flow.model._

/** Waits for a signal from outside: an approval, the webhook of a payment, a message. It is sent to the instance with
  * `POST /api/instances/<id>/signals/<signal>` (the body is its payload) or `FlowEngine.signal`. When it comes the node goes on
  * through `event` and writes the payload; with a `timeout`, if it does not come in time it goes on through `timeout`. The wait
  * is recorded, so it survives a restart.
  */
final class AwaitEventNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = AwaitEventNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = AwaitEventNode.evaluate(input).pure[F]
}

object AwaitEventNode {

  val Kind: String = "core.await-event"
  val Event: String = NodeOutput.SignalPort
  val Timeout: String = "timeout"

  private val Name = "^[A-Za-z0-9_.:-]{1,100}$".r

  final case class Params(signal: String, timeout: Option[String] = None)

  object Params {
    implicit val decoder: Decoder[Params] = Decoder.instance { c =>
      for {
        signal <- c.get[String]("signal")
        timeout <- c.get[Option[String]]("timeout")
      } yield Params(signal.trim, timeout.filter(_.trim.nonEmpty))
    }
  }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    durability = Durability.Durable,
    category = "Flow control",
    label = "Await event",
    description = "Waits for a signal sent to the instance (POST /api/instances/<id>/signals/<name>) and goes on with its payload; or through timeout if it does not come in time.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("signal", DataType.Str, description = Some("Name of the signal, such as approved")),
        ConfigSchema.Field("timeout", DataType.Str, required = false, description = Some("Give up after this long, such as 2d; without it, it waits forever"))
      )
    ),
    sideEffects = SideEffects.Pure,
    ports = _ => List(Port(Event, writes = Some(List(NodeOutput.SignalValue))), Port(Timeout, writes = Some(Nil))),
    defaultOutputs = _ => List(OutputDecl(NodeOutput.SignalValue, StatePath(List("event")), DataType.AnyJson)),
    checkParams = json =>
      json.as[Params] match {
        case Left(e) => List(e.message)
        case Right(p) =>
          (if (Name.findFirstIn(p.signal).isDefined) Nil else List(s"signal: '${p.signal}' must be letters, digits and _ . : -")) ++
            p.timeout.flatMap(t => CronNode.duration(t).left.toOption).map(e => s"timeout: $e").toList
      }
  )

  def evaluate(input: NodeInput): NodeOutput =
    input.params.as[Params].left.map(e => s"invalid configuration: ${e.message}").flatMap(p => p.timeout.fold[Either[String, Option[Long]]](Right(None))(t => CronNode.duration(t).map(d => Some(input.now + d))).map(p -> _)) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right((p, timeoutAt)) =>
        NodeOutput.awaitSignal(p.signal, timeoutAt, Timeout, Map("signal" -> Json.fromString(p.signal)) ++ timeoutAt.map(t => "timeoutAt" -> Json.fromLong(t)))
    }
}
