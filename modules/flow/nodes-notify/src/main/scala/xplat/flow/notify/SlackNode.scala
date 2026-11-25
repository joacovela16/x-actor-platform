package xplat.flow.notify

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType}

/** Posts a message to Slack with a connection: through its incoming webhook, or with its bot token (`chat.postMessage`) to the
  * channel of the node or of the connection. `blocks` (Block Kit) is optional; `text` is what notifications show.
  */
final class SlackNode[F[_]](connections: Connections[F], api: String = "https://slack.com/api/chat.postMessage")(implicit F: Async[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = SlackNode.descriptor

  def run(input: NodeInput): F[NodeOutput] =
    Notify.connection(connections, input, NotifyKinds.SlackKind).flatMap { conn =>
      (for {
        c <- conn
        text <- Notify.required(input, "text")
        channel <- Notify.text(input, "channel").map(_.orElse(c.text("channel")))
        blocks <- input.params.hcursor.downField("blocks").focus.filterNot(_.isNull).traverse(xplat.flow.nodes.Template.resolve(_, input))
        body = Json.fromFields(List("text" -> Json.fromString(text)) ++ channel.map("channel" -> Json.fromString(_)) ++ blocks.map("blocks" -> _))
        request <- (c.secrets.get("webhookUrl").filter(_.nonEmpty), c.secrets.get("token").filter(_.nonEmpty)) match {
          case (Some(url), _) => Notify.post(url, body.noSpaces, Map.empty)
          case (_, Some(token)) =>
            if (channel.isEmpty) Left("give the channel (with a token, the connection or the node must say it)")
            else Notify.post(api, body.noSpaces, Map("Authorization" -> s"Bearer $token"))
          case _ => Left(s"the connection '${c.name}' has neither webhookUrl nor token")
        }
      } yield request) match {
        case Left(problem) => F.pure(NodeOutput.failed(problem))
        case Right(request) =>
          Notify.send(request, retries = 2).map {
            case Left(e) => NodeOutput.failed(s"Slack did not answer: $e")
            case Right(a) if a.status / 100 != 2 => NodeOutput.failed(s"Slack answered ${a.status}: ${a.body.take(200)}")
            // The API answers 200 with ok: false when it refuses.
            case Right(a) =>
              val json = io.circe.parser.parse(a.body).toOption
              json.flatMap(_.hcursor.get[Boolean]("ok").toOption) match {
                case Some(false) => NodeOutput.failed(s"Slack refused it: ${json.flatMap(_.hcursor.get[String]("error").toOption).getOrElse(a.body.take(200))}")
                case _           => NodeOutput.ok()
              }
          }
      }
    }
}

object SlackNode {

  val Kind: String = "notify.slack"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Notify",
    label = "Slack",
    description = "Posts a message to Slack, with the webhook or the bot token of a connection.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("connection", DataType.Str, description = Some("Connection of kind slack")),
        ConfigSchema.Field("text", DataType.Str, description = Some("Such as Order ${state.order.id} failed")),
        ConfigSchema.Field("channel", DataType.Str, required = false, description = Some("Such as #alerts; that of the connection if empty")),
        ConfigSchema.Field("blocks", DataType.AnyJson, required = false, description = Some("Block Kit blocks, with ${state...} references"))
      )
    ),
    sideEffects = SideEffects.Write,
    reads = json => Notify.templateReads(json, "text", "channel") ++ json.hcursor.downField("blocks").focus.toList.flatMap(xplat.flow.nodes.Template.reads).map(StateRead(_, DataType.AnyJson)),
    checkParams = json => Notify.templateProblems(json, "text", "channel") ++ (if (json.hcursor.get[String]("text").toOption.exists(_.nonEmpty)) Nil else List("give text"))
  )
}
