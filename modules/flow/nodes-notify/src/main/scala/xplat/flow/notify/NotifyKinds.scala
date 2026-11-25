package xplat.flow.notify

import io.circe.Json
import xplat.flow.model.{ConfigSchema, DataType}
import xplat.flow.nodes.{ConnectionKind, Connections}

/** The connections of the plugin `notify`: an SMTP relay and a Slack workspace. */
object NotifyKinds {

  val SmtpKind: String = "smtp"
  val SlackKind: String = "slack"

  val smtp: ConnectionKind = ConnectionKind(
    SmtpKind,
    "SMTP (email)",
    ConfigSchema(
      List(
        ConfigSchema.Field("host", DataType.Str, description = Some("The relay, such as smtp.gmail.com")),
        ConfigSchema.Field("port", DataType.Num, required = false, default = Some(Json.fromInt(587))),
        ConfigSchema.Field("security", DataType.Str, required = false, default = Some(Json.fromString("starttls")), oneOf = List("starttls", "ssl", "none").map(Json.fromString), description = Some("starttls (587), ssl (465) or none (a local relay only)")),
        ConfigSchema.Field("username", DataType.Str, required = false),
        ConfigSchema.Field("password", DataType.Str, required = false, secret = true),
        ConfigSchema.Field("from", DataType.Str, description = Some("The sender, such as Flow <flow@example.com>"))
      )
    )
  )

  val slack: ConnectionKind = ConnectionKind(
    SlackKind,
    "Slack",
    ConfigSchema(
      List(
        ConfigSchema.Field("webhookUrl", DataType.Str, required = false, secret = true, description = Some("An incoming webhook (its channel is fixed)")),
        ConfigSchema.Field("token", DataType.Str, required = false, secret = true, description = Some("A bot token (xoxb-...), to post with chat.postMessage to any channel it is in")),
        ConfigSchema.Field("channel", DataType.Str, required = false, description = Some("The channel when the node does not say, such as #alerts"))
      )
    )
  )

  val all: List[ConnectionKind] = List(smtp, slack)

  def smtpSettings(c: Connections.Resolved): Either[String, Smtp.Settings] =
    for {
      host <- c.text("host").toRight(s"the connection '${c.name}' has no host")
      from <- c.text("from").toRight(s"the connection '${c.name}' has no from")
      security = c.text("security").getOrElse("starttls")
      _ <- Either.cond(Set("starttls", "ssl", "none").contains(security), (), s"security '$security' is not starttls, ssl or none")
      port = c.params.hcursor.get[Int]("port").toOption.getOrElse(if (security == "ssl") 465 else 587)
    } yield Smtp.Settings(host, port, security, c.text("username"), c.secrets.get("password").filter(_.nonEmpty), from)
}
