package xplat.flow.data

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.NodeType

/** Writes a value of the state as a text of JSON, CSV, XML or YAML (see [[Formats]]), as `text`. */
final class FormatNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = FormatNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = FormatNode.evaluate(input).pure[F]
}

object FormatNode {

  val Kind: String = "data.format"
  val Text: String = "text"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Data",
    label = "Format",
    description = "Writes a value of the state as a text of JSON, CSV (from a list of objects), XML or YAML.",
    config = ConfigSchema(ConfigSchema.Field("from", DataType.Str, description = Some("Path of the value, such as report.rows")) :: Formats.fields),
    sideEffects = SideEffects.Pure,
    defaultOutputs = _ => List(OutputDecl(Text, StatePath(List("text")), DataType.Str)),
    reads = json => ParseNode.from(json).toOption.map(StateRead(_, DataType.AnyJson)).toList,
    checkParams = json => ParseNode.from(json).left.toOption.toList ++ Formats.format(json).left.toOption ++ Formats.options(json).left.toOption
  )

  def evaluate(input: NodeInput): NodeOutput =
    (for {
      path <- ParseNode.from(input.params)
      format <- Formats.format(input.params)
      options <- Formats.options(input.params)
      value <- path.get(input.state).toRight(s"'$path' is not in the state")
      text <- Formats.write(format, value, options)
    } yield text) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(text)   => NodeOutput.ok(Map(Text -> Json.fromString(text)))
    }
}
