package xplat.flow.notify

import java.io.{BufferedReader, InputStreamReader, OutputStream}
import java.net.{InetSocketAddress, Socket}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.{Base64, UUID}
import javax.net.ssl.{SSLSocket, SSLSocketFactory}

/** A small SMTP client (RFC 5321), enough to send a message through a relay: TLS from the start (`ssl`, port 465) or after
  * `STARTTLS` (`starttls`, port 587), `AUTH PLAIN`, several recipients, and a MIME message with a text and an HTML part, both in
  * UTF-8. It blocks: run it on the blocking pool.
  */
object Smtp {

  final case class Settings(host: String, port: Int, security: String, username: Option[String], password: Option[String], from: String, timeoutMillis: Int = 30000)

  final case class Message(to: List[String], cc: List[String], bcc: List[String], subject: String, text: Option[String], html: Option[String], replyTo: Option[String] = None)

  final case class Failure(message: String) extends RuntimeException(message)

  private final class Conn(var socket: Socket) {
    var in = new BufferedReader(new InputStreamReader(socket.getInputStream, UTF_8))
    var out: OutputStream = socket.getOutputStream
    def reset(s: Socket): Unit = { socket = s; in = new BufferedReader(new InputStreamReader(s.getInputStream, UTF_8)); out = s.getOutputStream }
  }

  /** The reply: its code and its lines. */
  private def reply(c: Conn): (Int, List[String]) = {
    val lines = List.newBuilder[String]
    var line = c.in.readLine()
    if (line == null) throw Failure("the server closed the connection")
    lines += line
    while (line.length >= 4 && line.charAt(3) == '-') {
      line = c.in.readLine()
      if (line == null) throw Failure("the server closed the connection")
      lines += line
    }
    (scala.util.Try(line.take(3).toInt).getOrElse(0), lines.result())
  }

  private def send(c: Conn, command: String, expect: Int*): List[String] = {
    c.out.write((command + "\r\n").getBytes(UTF_8))
    c.out.flush()
    val (code, lines) = reply(c)
    if (!expect.contains(code)) throw Failure(s"${command.takeWhile(_ != ' ')} answered ${lines.mkString(" | ")}")
    lines
  }

  private def tls(socket: Socket, host: String, port: Int): SSLSocket = {
    val s = SSLSocketFactory.getDefault.asInstanceOf[SSLSocketFactory].createSocket(socket, host, port, true).asInstanceOf[SSLSocket]
    val params = s.getSSLParameters
    params.setEndpointIdentificationAlgorithm("HTTPS") // the certificate must be of the host
    s.setSSLParameters(params)
    s.startHandshake()
    s
  }

  /** Sends it; the id of the message. */
  def deliver(s: Settings, m: Message): String = {
    val plain = new Socket()
    plain.connect(new InetSocketAddress(s.host, s.port), s.timeoutMillis)
    plain.setSoTimeout(s.timeoutMillis)
    val c = new Conn(if (s.security == "ssl") tls(plain, s.host, s.port) else plain)
    try {
      val (greeting, lines) = reply(c)
      if (greeting != 220) throw Failure(s"the server does not accept mail: ${lines.mkString(" | ")}")
      var ehlo = send(c, "EHLO flow", 250)
      if (s.security == "starttls") {
        if (!ehlo.exists(_.toUpperCase.contains("STARTTLS"))) throw Failure("the server does not offer STARTTLS")
        send(c, "STARTTLS", 220)
        c.reset(tls(c.socket, s.host, s.port))
        ehlo = send(c, "EHLO flow", 250)
      }
      s.username.foreach { user =>
        val token = Base64.getEncoder.encodeToString(s"\u0000$user\u0000${s.password.getOrElse("")}".getBytes(UTF_8))
        send(c, s"AUTH PLAIN $token", 235)
      }
      send(c, s"MAIL FROM:<${address(s.from)}>", 250)
      (m.to ++ m.cc ++ m.bcc).foreach(r => send(c, s"RCPT TO:<${address(r)}>", 250, 251))
      send(c, "DATA", 354)
      val id = s"<${UUID.randomUUID()}@${s.from.split('@').lastOption.map(_.takeWhile(_ != '>')).getOrElse("flow")}>"
      // A line that starts with a dot gets another, so it is not taken for the end.
      val body = render(s.from, m, id).split("\r\n", -1).map(l => if (l.startsWith(".")) "." + l else l).mkString("\r\n")
      c.out.write((body + "\r\n.\r\n").getBytes(UTF_8))
      c.out.flush()
      val (code, accepted) = reply(c)
      if (code != 250) throw Failure(s"the message was not accepted: ${accepted.mkString(" | ")}")
      scala.util.Try(send(c, "QUIT", 221))
      id
    } finally scala.util.Try(c.socket.close())
  }

  /** `Ana <ana@x.com>` or `ana@x.com` gives `ana@x.com`. A line break in it is refused, so no header can be added. */
  def address(a: String): String = {
    if (a.exists(ch => ch == '\r' || ch == '\n')) throw Failure(s"'$a' is not an address")
    val inner = if (a.contains('<')) a.dropWhile(_ != '<').drop(1).takeWhile(_ != '>') else a
    if (!inner.trim.matches("[^@\\s<>]+@[^@\\s<>]+")) throw Failure(s"'$a' is not an address")
    inner.trim
  }

  private def header(text: String): String =
    if (text.forall(ch => ch >= 32 && ch < 127)) text else s"=?UTF-8?B?${Base64.getEncoder.encodeToString(text.getBytes(UTF_8))}?="

  private def part(contentType: String, text: String): String =
    s"Content-Type: $contentType; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n" +
      Base64.getMimeEncoder(76, "\r\n".getBytes(UTF_8)).encodeToString(text.getBytes(UTF_8)) + "\r\n"

  def render(from: String, m: Message, id: String): String = {
    val clean = (t: String) => t.replaceAll("[\r\n]+", " ")
    val headers = List(
      Some(s"From: ${clean(from)}"),
      Some(s"To: ${m.to.map(clean).mkString(", ")}"),
      Some(m.cc).filter(_.nonEmpty).map(cc => s"Cc: ${cc.map(clean).mkString(", ")}"),
      m.replyTo.map(r => s"Reply-To: ${clean(r)}"),
      Some(s"Subject: ${header(clean(m.subject))}"),
      Some(s"Date: ${ZonedDateTime.now().format(DateTimeFormatter.RFC_1123_DATE_TIME)}"),
      Some(s"Message-ID: $id"),
      Some("MIME-Version: 1.0")
    ).flatten.mkString("\r\n")
    (m.text, m.html) match {
      case (Some(t), Some(h)) =>
        val b = s"=_${UUID.randomUUID().toString.replace("-", "")}"
        s"$headers\r\nContent-Type: multipart/alternative; boundary=\"$b\"\r\n\r\n--$b\r\n${part("text/plain", t)}--$b\r\n${part("text/html", h)}--$b--"
      case (None, Some(h)) => s"$headers\r\n${part("text/html", h)}"
      case (t, None)       => s"$headers\r\n${part("text/plain", t.getOrElse(""))}"
    }
  }
}
