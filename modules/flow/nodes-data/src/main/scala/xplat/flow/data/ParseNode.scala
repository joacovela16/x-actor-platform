package xplat.flow.data

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.NodeType

/** Reads a text of the state as JSON, CSV, XML or YAML (see [[Formats]]) and writes the value as `value`. */
final class ParseNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = ParseNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = ParseNode.evaluate(input).pure[F]
}

object ParseNode {

  val Kind: String = "data.parse"
  val Value: String = "value"

  def from(json: Json): Either[String, StatePath] = json.hcursor.get[String]("from").left.map(_ => "give from, the path of the text").flatMap(StatePath.parse)

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Data",
    label = "Parse",
    description = "Reads a text of the state as JSON, CSV (a list of objects), XML or YAML, and writes the value.",
    config = ConfigSchema(ConfigSchema.Field("from", DataType.Str, description = Some("Path of the text, such as request.body")) :: Formats.fields),
    sideEffects = SideEffects.Pure,
    defaultOutputs = _ => List(OutputDecl(Value, StatePath(List("parsed")), DataType.AnyJson)),
    reads = json => from(json).toOption.map(StateRead(_, DataType.Str)).toList,
    checkParams = json => from(json).left.toOption.toList ++ Formats.format(json).left.toOption ++ Formats.options(json).left.toOption
  )

  def evaluate(input: NodeInput): NodeOutput =
    (for {
      path <- from(input.params)
      format <- Formats.format(input.params)
      options <- Formats.options(input.params)
      text <- path.get(input.state).toRight(s"'$path' is not in the state").flatMap(v => v.asString.toRight(s"'$path' is not a text"))
      value <- Formats.parse(format, text, options)
    } yield value) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(value)  => NodeOutput.ok(Map(Value -> value))
    }
}
