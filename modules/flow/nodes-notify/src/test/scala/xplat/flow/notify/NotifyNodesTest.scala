package xplat.flow.notify

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.sun.net.httpserver.HttpServer
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._
import xplat.flow.nodes.Connections

import java.io.{BufferedReader, InputStreamReader, PrintWriter}
import java.net.{InetSocketAddress, ServerSocket}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._

class NotifyNodesTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)

  private def connections(cs: Connections.Resolved*): Connections[IO] = name => IO.pure(cs.find(_.name == name))

  /** An SMTP server that accepts one message and keeps the conversation. */
  private def smtpServer(): (Int, ConcurrentLinkedQueue[String]) = {
    val server = new ServerSocket(0)
    val lines = new ConcurrentLinkedQueue[String]()
    val t = new Thread(() => {
      val s = server.accept()
      val in = new BufferedReader(new InputStreamReader(s.getInputStream, UTF_8))
      val out = new PrintWriter(s.getOutputStream, true)
      def say(t: String): Unit = { out.print(t + "\r\n"); out.flush() }
      say("220 fake")
      var data = false
      var line = in.readLine()
      while (line != null) {
        lines.add(line)
        if (data) { if (line == ".") { data = false; say("250 queued") } }
        else if (line.startsWith("EHLO")) { out.print("250-fake\r\n250 AUTH PLAIN\r\n"); out.flush() }
        else if (line.startsWith("AUTH")) say("235 ok")
        else if (line == "DATA") { data = true; say("354 go") }
        else if (line == "QUIT") { say("221 bye"); line = null }
        else say("250 ok")
        if (line != null) line = in.readLine()
      }
      s.close(); server.close()
    })
    t.setDaemon(true)
    t.start()
    (server.getLocalPort, lines)
  }

  "notify.email talks SMTP: auth, recipients and a MIME message" in {
    val (port, lines) = smtpServer()
    val smtp = Connections.Resolved("mail", "smtp", json(s"""{"host":"127.0.0.1","port":$port,"security":"none","username":"u","from":"Flow <flow@x.com>"}"""), Map("password" -> "p"))
    val out = new EmailNode[IO](connections(smtp))
      .run(NodeInput(json("""{"connection":"mail","to":"${state.to}","cc":"c@x.com","subject":"Pedido ${state.id} ✓","text":"hola\n.dot","html":"<b>hola</b>"}"""), json("""{"to":["a@x.com","b@x.com"],"id":7}""")))
      .unsafeRunSync()
    out.error shouldBe None
    out.values(EmailNode.MessageId).asString.get should endWith("@x.com>")
    val all = lines.asScala.toList
    all should contain("MAIL FROM:<flow@x.com>")
    all.filter(_.startsWith("RCPT")) shouldBe List("RCPT TO:<a@x.com>", "RCPT TO:<b@x.com>", "RCPT TO:<c@x.com>")
    all should contain(s"AUTH PLAIN ${Base64.getEncoder.encodeToString("\u0000u\u0000p".getBytes(UTF_8))}")
    all.exists(_.startsWith("Subject: =?UTF-8?B?")) shouldBe true
    all.exists(_.contains("multipart/alternative")) shouldBe true
  }

  "an address with a line break is refused, so no header can be injected" in {
    an[Smtp.Failure] should be thrownBy Smtp.address("a@x.com\r\nBcc: evil@x.com")
  }

  /** An HTTP server that answers `status` and keeps each request (headers and body). */
  private def httpServer(answers: List[(Int, String)]): (String, ConcurrentLinkedQueue[(Map[String, String], String)], () => Unit) = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val got = new ConcurrentLinkedQueue[(Map[String, String], String)]()
    val queue = new java.util.concurrent.atomic.AtomicInteger(0)
    server.createContext("/", ex => {
      val body = new String(ex.getRequestBody.readAllBytes(), UTF_8)
      got.add((ex.getRequestHeaders.asScala.map { case (k, v) => k.toLowerCase -> v.asScala.head }.toMap, body))
      val (status, answer) = answers(math.min(queue.getAndIncrement(), answers.size - 1))
      val bytes = answer.getBytes(UTF_8)
      ex.sendResponseHeaders(status, bytes.length.toLong)
      ex.getResponseBody.write(bytes)
      ex.close()
    })
    server.start()
    (s"http://127.0.0.1:${server.getAddress.getPort}", got, () => server.stop(0))
  }

  "notify.slack posts to the webhook of the connection, and fails when the API says ok: false" in {
    val (url, got, stop) = httpServer(List(200 -> "ok", 200 -> """{"ok":false,"error":"channel_not_found"}"""))
    try {
      val hook = Connections.Resolved("s", "slack", Json.obj(), Map("webhookUrl" -> s"$url/hook"))
      val bot = Connections.Resolved("b", "slack", json("""{"channel":"#x"}"""), Map("token" -> "xoxb-1"))
      val node = new SlackNode[IO](connections(hook, bot), api = s"$url/api")
      node.run(NodeInput(json("""{"connection":"s","text":"order ${state.id} failed"}"""), json("""{"id":3}"""))).unsafeRunSync().error shouldBe None
      got.asScala.head._2 shouldBe """{"text":"order 3 failed"}"""
      val refused = node.run(NodeInput(json("""{"connection":"b","text":"hi"}"""), Json.obj())).unsafeRunSync()
      refused.error.get should include("channel_not_found")
      got.asScala.last._1("authorization") shouldBe "Bearer xoxb-1"
    } finally stop()
  }

  "notify.webhook signs the body, tries again on 5xx and writes the answer" in {
    val (url, got, stop) = httpServer(List(503 -> "busy", 200 -> """{"accepted":true}"""))
    try {
      val key = Connections.Resolved("k", "secret", Json.obj(), Map("token" -> "shh"))
      val out = new WebhookNode[IO](connections(key))
        .run(NodeInput(json(s"""{"url":"$url/in","body":{"id":"$${state.id}"},"connection":"k","retries":2}"""), json("""{"id":9}"""), instanceId = "i", nodeId = "w"))
        .unsafeRunSync()
      out.values(WebhookNode.Response) shouldBe json("""{"status":200,"body":{"accepted":true}}""")
      val (headers, body) = got.asScala.last
      body shouldBe """{"id":9}"""
      val mac = javax.crypto.Mac.getInstance("HmacSHA256")
      mac.init(new javax.crypto.spec.SecretKeySpec("shh".getBytes(UTF_8), "HmacSHA256"))
      headers("x-webhook-signature") shouldBe "sha256=" + mac.doFinal(body.getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString
      headers("idempotency-key") shouldBe "i:w"
      got.size shouldBe 2
    } finally stop()
  }
}
