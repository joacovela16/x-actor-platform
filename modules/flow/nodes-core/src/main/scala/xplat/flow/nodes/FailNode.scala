package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._

/** Fails on purpose, with a message (it can have `${state...}` references), so a branch can say that something is wrong. Like
  * any failure it goes through `error`: a flow that catches it there goes on, one that does not ends as failed.
  */
final class FailNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = FailNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = FailNode.evaluate(input).pure[F]
}

object FailNode {

  val Kind: String = "core.fail"

  private def message(json: Json): String = json.hcursor.get[String]("message").getOrElse("")

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Flow control",
    label = "Fail",
    description = "Fails with a message, so the flow ends as failed or goes through the error port of whoever catches it.",
    config = ConfigSchema(List(ConfigSchema.Field("message", DataType.Str, description = Some("Why, such as 'order ${state.order.id} has no lines'")))),
    sideEffects = SideEffects.Pure,
    ports = _ => Nil,
    reads = json => Template.textReads(message(json)).map(StateRead(_, DataType.AnyJson)),
    checkParams = json => Template.textProblems(message(json))
  )

  def evaluate(input: NodeInput): NodeOutput =
    NodeOutput.failed(Template.text(message(input.params), input).fold(p => s"${message(input.params)} ($p)", identity))
}
