package xplat.flow.notify

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType, Template}

import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/** Sends an event to a webhook: POSTs a JSON body made from the state and tries again (1 s, 2 s, 4 s...) when it fails or answers
  * 429 / 5xx. With a connection of kind `secret` it signs the body: `<header>: sha256=<hex HMAC-SHA256 of the body>`, and sends
  * the time in `X-Webhook-Timestamp`, as the receiver checks it. It writes the status and the answer as `response`.
  */
final class WebhookNode[F[_]](connections: Connections[F])(implicit F: Async[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = WebhookNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = {
    val key: F[Either[String, Option[String]]] = input.params.hcursor.get[String]("connection").toOption.filter(_.nonEmpty) match {
      case None => F.pure(Right(None))
      case Some(name) =>
        connections.resolve(name).map {
          case None    => Left(s"there is no connection '$name'")
          case Some(c) => c.secrets.get("token").filter(_.nonEmpty).map(Some(_)).toRight(s"the connection '$name' has no token (it must be of kind secret)")
        }
    }
    key.flatMap { k =>
      (for {
        secret <- k
        url <- Notify.required(input, "url")
        body <- Template.resolve(input.params.hcursor.downField("body").focus.getOrElse(Json.obj()), input)
        headers <- input.params.hcursor.getOrElse[Map[String, String]]("headers")(Map.empty).leftMap(_.message).flatMap(_.toList.traverse { case (n, v) => Template.resolve(Json.fromString(v), input).map(j => n -> j.asString.getOrElse(j.noSpaces)) })
        header = input.params.hcursor.get[String]("signatureHeader").toOption.filter(_.nonEmpty).getOrElse("X-Webhook-Signature")
        text = body.noSpaces
        signed = secret.fold(Map.empty[String, String]) { s =>
          val mac = Mac.getInstance("HmacSHA256")
          mac.init(new SecretKeySpec(s.getBytes("UTF-8"), "HmacSHA256"))
          Map(header -> ("sha256=" + mac.doFinal(text.getBytes("UTF-8")).map(b => f"${b & 0xff}%02x").mkString), "X-Webhook-Timestamp" -> (input.now / 1000).toString)
        }
        request <- Notify.post(url, text, headers.toMap ++ signed ++ Map("Idempotency-Key" -> s"${input.instanceId}:${input.nodeId}"))
      } yield request) match {
        case Left(problem) => F.pure(NodeOutput.failed(problem))
        case Right(request) =>
          val retries = input.params.hcursor.get[Int]("retries").getOrElse(3).max(0).min(8)
          Notify.send(request, retries).map {
            case Left(e)                         => NodeOutput.failed(s"the webhook did not answer: $e")
            case Right(a) if a.status / 100 != 2 => NodeOutput.failed(s"the webhook answered ${a.status}: ${a.body.take(200)}")
            case Right(a) =>
              val answer = io.circe.parser.parse(a.body).getOrElse(Json.fromString(a.body))
              NodeOutput.ok(Map(WebhookNode.Response -> Json.obj("status" -> Json.fromInt(a.status), "body" -> answer)))
          }
      }
    }
  }
}

object WebhookNode {

  val Kind: String = "notify.webhook"
  val Response: String = "response"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Notify",
    label = "Webhook",
    description = "POSTs an event to a URL, signed with HMAC if it has a connection, and tries again when it fails.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("url", DataType.Str, description = Some("Such as https://example.com/hooks/orders")),
        ConfigSchema.Field("body", DataType.AnyJson, required = false, default = Some(Json.obj()), description = Some("The JSON body, with ${state...} references")),
        ConfigSchema.Field("headers", DataType.AnyJson, required = false, default = Some(Json.obj())),
        ConfigSchema.Field("connection", DataType.Str, required = false, description = Some("Connection of kind secret whose token signs the body")),
        ConfigSchema.Field("signatureHeader", DataType.Str, required = false, default = Some(Json.fromString("X-Webhook-Signature"))),
        ConfigSchema.Field("retries", DataType.Num, required = false, default = Some(Json.fromInt(3)), description = Some("Times to try again, up to 8"))
      )
    ),
    sideEffects = SideEffects.Write,
    defaultOutputs = _ => List(OutputDecl(Response, StatePath(List(Response)), DataType.AnyJson)),
    reads = json => Notify.templateReads(json, "url") ++ json.hcursor.downField("body").focus.toList.flatMap(Template.reads).map(StateRead(_, DataType.AnyJson)),
    checkParams = json => Notify.templateProblems(json, "url") ++ json.hcursor.downField("body").focus.toList.flatMap(Template.problems) ++ (if (json.hcursor.get[String]("url").toOption.exists(_.nonEmpty)) Nil else List("give url"))
  )
}
