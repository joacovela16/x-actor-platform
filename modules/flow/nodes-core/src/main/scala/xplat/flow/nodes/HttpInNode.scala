package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.{Decoder, Json}
import xplat.flow.model._

/** The way in of an HTTP request to an ephemeral flow: the request that reaches `method` + `path` (under the prefix of the hooks)
  * runs the part of the flow that hangs from this node, in memory. A flow can have several, one per endpoint.
  *
  * The request is in the state at `request` before anything runs: `method`, `path`, `params` (those of the path: `{id}`), `query`,
  * `headers` (by lower case name) and `body`. The node only lets the run go on through `out`; a `core.respond` after it answers.
  */
final class HttpInNode[F[_]: Applicative] extends NodeType[F] {
  val descriptor: NodeDescriptor = HttpInNode.descriptor
  def run(input: NodeInput): F[NodeOutput] = {
    val given = input.state.hcursor.downField(HttpInNode.RequestKey).focus.flatMap(_.asObject).getOrElse(io.circe.JsonObject.empty)
    NodeOutput.ok(Map(HttpInNode.RequestKey -> HttpInNode.Empty.deepMerge(Json.fromJsonObject(given)))).pure[F]
  }
}

object HttpInNode {

  val Kind: String = "core.http-in"

  /** Where the request is in the state. */
  val RequestKey: String = "request"

  val Methods: List[String] = List("GET", "POST", "PUT", "PATCH", "DELETE")

  /** @param body
    *   `json`: the body is read whole before the run and is in the state (JSON, or the text if it is not JSON). `stream`: it is
    *   not read, the state has a handle in its place, and a `stream.source.body` node reads it when the flow gets to it.
    */
  final case class Params(method: String = "GET", path: String = "", body: String = "json") {
    def httpMethod: String = method.toUpperCase
    def streamsBody: Boolean = body == "stream"
  }

  val BodyModes: List[String] = List("json", "stream")

  object Params {
    implicit val decoder: Decoder[Params] = Decoder.instance { c =>
      for {
        method <- c.getOrElse[String]("method")("GET")
        path <- c.getOrElse[String]("path")("")
        body <- c.getOrElse[String]("body")("json")
      } yield Params(method, path, body)
    }
  }

  def params(json: Json): Either[String, Params] = json.as[Params].left.map(_.message)

  /** A request with nothing in it: what is missing from the one given is taken from here (a run from the editor has no request). */
  val Empty: Json = Json.obj(
    "method" -> Json.fromString(""),
    "path" -> Json.fromString(""),
    "params" -> Json.obj(),
    "query" -> Json.obj(),
    "headers" -> Json.obj(),
    "body" -> Json.Null
  )

  /** The type of the request in the state. */
  private val RequestFields: Map[String, DataType] =
    Map(
      "method" -> DataType.Str,
      "path" -> DataType.Str,
      "params" -> DataType.AnyJson,
      "query" -> DataType.AnyJson,
      "headers" -> DataType.AnyJson,
      "body" -> DataType.AnyJson
    )

  val RequestType: DataType = DataType.Obj(RequestFields)

  /** The type of the request for a node with these params: the parameters of its path are each a text (`{id}` -> `params.id: str`). */
  def requestType(json: Json): DataType =
    params(json).toOption.flatMap(p => HookPath.parse(p.path).toOption) match {
      case Some(path) if path.params.nonEmpty =>
        DataType.Obj(RequestFields.updated("params", DataType.Obj(path.params.map(_ -> (DataType.Str: DataType)).toMap)))
      case _ => RequestType
    }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Triggers",
    label = "HTTP in",
    description = "The way in of an HTTP request to an ephemeral flow: method and path (with {params}). The request is at `request` in the state; a Respond node answers it.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("method", DataType.Str, required = false, default = Some(Json.fromString("GET")), oneOf = Methods.map(Json.fromString), description = Some("HTTP method")),
        ConfigSchema.Field("path", DataType.Str, description = Some("Path under the prefix of the hooks, such as orders/{id}")),
        ConfigSchema.Field("body", DataType.Str, required = false, default = Some(Json.fromString("json")), oneOf = BodyModes.map(Json.fromString), description = Some("json: read whole, into request.body; stream: left unread for a Request body node (a file, NDJSON...)"))
      )
    ),
    sideEffects = SideEffects.Pure,
    durability = Durability.Ephemeral,
    inputs = _ => Nil,
    defaultOutputs = json => List(OutputDecl(RequestKey, StatePath(List(RequestKey)), requestType(json))),
    checkParams = json =>
      params(json) match {
        case Left(e) => List(e)
        case Right(p) =>
          (if (Methods.contains(p.httpMethod)) Nil else List(s"unknown method '${p.method}'")) ++
            (if (BodyModes.contains(p.body)) Nil else List(s"unknown body '${p.body}': ${BodyModes.mkString(", ")}")) ++
            (if (HookPath.split(p.path).isEmpty) List("the path is empty") else HookPath.parse(p.path).left.toOption.toList.flatten)
      }
  )
}
