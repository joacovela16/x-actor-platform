package xplat.flow.auth

import cats.effect.kernel.Async
import cats.syntax.all._
import io.circe.{Json, JsonObject}
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType, Template}

/** Authenticates the bearer token of a request with pac4j: it checks its signature (with the keys of the issuer's JWKS, or a shared
  * secret), that it has not expired and, if the connection says so, its issuer and its audience.
  *
  * With a valid token it leaves through `out` and writes `auth`: `sub`, `roles` (from the claim the connection names) and `claims`.
  * Without one it leaves through `denied` and writes nothing; why is in `info.reason` (the audit of a durable flow shows it). The token itself
  * is never written: in an ephemeral flow it is already in `request.headers`, in memory.
  *
  * It is a filter: `denied` usually goes to a `core.respond` with 401.
  */
final class Pac4jNode[F[_]](connections: Connections[F], verifiers: JwtVerifier.Cache[F])(implicit F: Async[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = Pac4jNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = {
    val c = input.params.hcursor
    val connection = c.get[String]("connection").toOption.filter(_.nonEmpty)
    // An empty or missing token is a denial, not a failure: the request did not carry one.
    val source = c.get[String]("token").toOption.filter(_.trim.nonEmpty).getOrElse(Pac4jNode.DefaultToken)
    val header = Template.text(source, input).toOption.filter(_.trim.nonEmpty)
    (connection, header) match {
      case (None, _) => F.pure(NodeOutput.failed("connection is empty"))
      case (_, None) => F.pure(Pac4jNode.denied("there is no token"))
      case (Some(name), Some(raw)) =>
        connections.resolve(name).flatMap {
          case None => F.pure(NodeOutput.failed(s"there is no connection '$name'"))
          case Some(conn) =>
            JwtVerifier.Settings.of(conn) match {
              case Left(problem) => F.pure(NodeOutput.failed(s"connection '$name': $problem"))
              case Right(settings) =>
                verifiers.get(name, settings).flatMap(_.verify(Pac4jNode.bearer(raw))).map {
                  case Left(reason) => Pac4jNode.denied(reason)
                  case Right(p)     => NodeOutput.ok(Map(Pac4jNode.Output -> p.asJson))
                }
            }
        }
    }
  }
}

object Pac4jNode {

  val Kind: String = "auth.pac4j"
  val Output: String = "auth"
  val Denied: String = "denied"

  /** Where the token is unless the node says otherwise: the `Authorization` header of the request of an ephemeral flow. */
  val DefaultToken: String = "${state.request.headers.authorization}"

  /** The token without `Bearer `, if it has it. */
  def bearer(raw: String): String = {
    val t = raw.trim
    if (t.regionMatches(true, 0, "Bearer ", 0, 7)) t.drop(7).trim else t
  }

  def denied(reason: String): NodeOutput = NodeOutput(port = Denied, info = Map("reason" -> Json.fromString(reason)))

  /** Who the token says the caller is. */
  final case class Profile(sub: String, roles: List[String], claims: JsonObject) {
    def asJson: Json = Json.obj("sub" -> Json.fromString(sub), "roles" -> Json.fromValues(roles.map(Json.fromString)), "claims" -> Json.fromJsonObject(claims))
  }

  val ProfileType: DataType = DataType.Obj(Map("sub" -> DataType.Str, "roles" -> DataType.ListOf(DataType.Str), "claims" -> DataType.AnyJson))

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Auth",
    label = "Authenticate (pac4j)",
    description = "Checks the bearer token of the request (JWT, with the JWKS of the issuer or a shared secret). Valid: out, with `auth` = {sub, roles, claims}. Not valid: denied.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("connection", DataType.Str, description = Some("Connection of kind auth.jwt: issuer, audience, JWKS or secret")),
        ConfigSchema.Field(
          "token",
          DataType.Str,
          required = false,
          default = Some(Json.fromString(DefaultToken)),
          description = Some("Where the token is; 'Bearer ' is taken off")
        )
      )
    ),
    sideEffects = SideEffects.Read,
    ports = _ => List(Port(Port.Out), Port(Denied, writes = Some(Nil))),
    defaultOutputs = _ => List(OutputDecl(Output, StatePath(List(Output)), ProfileType)),
    durability = Durability.Any
  )
}
