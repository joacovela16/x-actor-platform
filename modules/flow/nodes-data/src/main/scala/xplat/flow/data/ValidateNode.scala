package xplat.flow.data

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.NodeType

/** Checks a value of the state against a JSON Schema ([[JsonSchema]]): through `valid` when it follows it, through `invalid` with
  * every problem (`[{path, message}]`) when it does not; the body of a request before it is used, for example.
  */
final class ValidateNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = ValidateNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = ValidateNode.evaluate(input).pure[F]
}

object ValidateNode {

  val Kind: String = "data.validate"
  val Valid: String = "valid"
  val Invalid: String = "invalid"
  val Problems: String = "problems"

  final case class Params(path: StatePath, schema: JsonSchema)

  def params(json: Json): Either[String, Params] =
    for {
      text <- json.hcursor.getOrElse[String]("path")("request.body").left.map(_.message)
      path <- StatePath.parse(text)
      schema <- JsonSchema(json.hcursor.downField("schema").focus.getOrElse(Json.Null))
    } yield Params(path, schema)

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Data",
    label = "Validate",
    description = "Checks a value of the state against a JSON Schema: valid, or invalid with every problem and where it is.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("path", DataType.Str, required = false, default = Some(Json.fromString("request.body")), description = Some("The value to check, such as request.body")),
        ConfigSchema.Field("schema", DataType.AnyJson, description = Some("JSON Schema, such as {\"type\": \"object\", \"required\": [\"id\"]}"))
      )
    ),
    sideEffects = SideEffects.Pure,
    ports = _ => List(Port(Valid, writes = Some(Nil)), Port(Invalid, writes = Some(List(Problems)))),
    defaultOutputs = _ => List(OutputDecl(Problems, StatePath(List(Problems)), DataType.ListOf(DataType.Obj(Map("path" -> DataType.Str, "message" -> DataType.Str))))),
    reads = json => params(json).toOption.map(p => StateRead(p.path, DataType.AnyJson)).toList,
    checkParams = json => params(json).left.toOption.toList
  )

  def evaluate(input: NodeInput): NodeOutput =
    params(input.params) match {
      case Left(problem) => NodeOutput.failed(s"invalid configuration: $problem")
      case Right(p) =>
        // A value that is not there is checked as null, so a schema that requires it says so.
        p.schema.validate(p.path.get(input.state).getOrElse(Json.Null)) match {
          case Nil      => NodeOutput.via(Valid)
          case problems => NodeOutput(Map(Problems -> Json.fromValues(problems.map(_.toJson))), Invalid)
        }
    }
}
