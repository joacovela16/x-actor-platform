package xplat.flow.stream

import cats.effect.{IO, Ref}
import com.sun.net.httpserver.HttpServer
import io.circe.Json
import xplat.flow.model._

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger

class HttpSourceTest extends StreamSpec {

  private def withServer[A](f: String => IO[A]): IO[A] = {
    val polls = new AtomicInteger(0)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    def answer(ex: com.sun.net.httpserver.HttpExchange, text: String): Unit = {
      val b = text.getBytes(UTF_8); ex.sendResponseHeaders(200, b.length.toLong); ex.getResponseBody.write(b); ex.close()
    }
    server.createContext("/poll", ex => answer(ex, if (polls.getAndIncrement() == 0) """{"data":[{"id":1},{"id":2}]}""" else """{"data":[{"id":2},{"id":3}]}"""))
    server.createContext("/sse", ex => answer(ex, "event: x\ndata: {\"n\":1}\n\ndata: plain\ndata: text\n\n: comment\n\n"))
    server.createContext("/nd", ex => answer(ex, "{\"a\":1}\n\n{\"a\":2}\n"))
    server.start()
    f(s"http://127.0.0.1:${server.getAddress.getPort}").guarantee(IO(server.stop(0)))
  }

  private def read(params: Json): IO[List[Json]] =
    for {
      metrics <- NodeMetrics.make[IO]()
      dead <- Ref.of[IO, Vector[Json]](Vector.empty)
      node = NodeDef("h", HttpSource.Kind, params)
      ctx = new StreamContext[IO](node, NodeInput(params, Json.obj()), true, metrics, dead, IO.pure(0L), 10)
      out <- new HttpSource[IO].open(ctx).map(_.value).compile.toList
    } yield out

  "polls a JSON API, takes the list at items and does not give an element twice" in withServer { url =>
    read(Json.obj("url" -> Json.fromString(s"$url/poll"), "items" -> Json.fromString("data"), "dedupeBy" -> Json.fromString("id"), "maxPolls" -> Json.fromInt(2), "interval" -> Json.fromString("1s")))
      .map(_ shouldBe List(json("""{"id":1}"""), json("""{"id":2}"""), json("""{"id":3}""")))
  }

  "reads Server-Sent Events and NDJSON" in withServer { url =>
    for {
      sse <- read(Json.obj("url" -> Json.fromString(s"$url/sse"), "mode" -> Json.fromString("sse")))
      nd <- read(Json.obj("url" -> Json.fromString(s"$url/nd"), "mode" -> Json.fromString("ndjson")))
    } yield {
      sse shouldBe List(json("""{"n":1}"""), Json.fromString("plain\ntext"))
      nd shouldBe List(json("""{"a":1}"""), json("""{"a":2}"""))
    }
  }
}
