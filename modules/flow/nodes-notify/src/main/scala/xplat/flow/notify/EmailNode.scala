package xplat.flow.notify

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType}

/** Sends an email through the SMTP relay of a connection: to, cc, bcc, subject, a text and / or an HTML body, all of them with
  * `${state...}` references. It writes the id of the message as `messageId`.
  */
final class EmailNode[F[_]](connections: Connections[F])(implicit F: Async[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = EmailNode.descriptor

  def run(input: NodeInput): F[NodeOutput] =
    Notify.connection(connections, input, NotifyKinds.SmtpKind).flatMap { conn =>
      (for {
        c <- conn
        settings <- NotifyKinds.smtpSettings(c)
        to <- Notify.addresses(input, "to").filterOrElse(_.nonEmpty, "give to")
        cc <- Notify.addresses(input, "cc")
        bcc <- Notify.addresses(input, "bcc")
        subject <- Notify.required(input, "subject")
        text <- Notify.text(input, "text")
        html <- Notify.text(input, "html")
        replyTo <- Notify.text(input, "replyTo")
        _ <- Either.cond(text.isDefined || html.isDefined, (), "give text or html")
      } yield (settings, Smtp.Message(to, cc, bcc, subject, text, html, replyTo))) match {
        case Left(problem) => F.pure(NodeOutput.failed(problem))
        case Right((s, m)) =>
          F.blocking(Smtp.deliver(s, m)).attempt.map {
            case Right(id) => NodeOutput.ok(Map(EmailNode.MessageId -> Json.fromString(id)))
            case Left(e)   => NodeOutput.failed(s"the email was not sent: ${Option(e.getMessage).getOrElse(e.toString)}")
          }
      }
    }
}

object EmailNode {

  val Kind: String = "notify.email"
  val MessageId: String = "messageId"

  private val texts = List("to", "cc", "bcc", "subject", "text", "html", "replyTo")

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Notify",
    label = "Email",
    description = "Sends an email through an SMTP connection, with a text and / or HTML body taken from the state.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("connection", DataType.Str, description = Some("Connection of kind smtp")),
        ConfigSchema.Field("to", DataType.Str, description = Some("Addresses, with commas, or a reference to a list: ${state.order.email}")),
        ConfigSchema.Field("cc", DataType.Str, required = false),
        ConfigSchema.Field("bcc", DataType.Str, required = false),
        ConfigSchema.Field("replyTo", DataType.Str, required = false),
        ConfigSchema.Field("subject", DataType.Str, description = Some("Such as Order ${state.order.id} confirmed")),
        ConfigSchema.Field("text", DataType.Str, required = false, description = Some("The body as text")),
        ConfigSchema.Field("html", DataType.Str, required = false, description = Some("The body as HTML"))
      )
    ),
    sideEffects = SideEffects.Write,
    defaultOutputs = _ => List(OutputDecl(MessageId, StatePath(List("email", MessageId)), DataType.Str)),
    reads = json => Notify.templateReads(json, texts: _*),
    checkParams = json =>
      Notify.templateProblems(json, texts: _*) ++
        (if (json.hcursor.get[String]("text").toOption.exists(_.nonEmpty) || json.hcursor.get[String]("html").toOption.exists(_.nonEmpty)) Nil else List("give text or html"))
  )
}
