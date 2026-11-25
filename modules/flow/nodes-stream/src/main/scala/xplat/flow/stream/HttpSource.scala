package xplat.flow.stream

import cats.effect.Async
import cats.syntax.all._
import fs2.{Stream, text}
import io.circe.Json
import xplat.flow.model._

import java.io.InputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration => JDuration}
import scala.concurrent.duration._

/** Reads an HTTP endpoint as a stream, with the client of the JDK:
  *
  *   - `poll`: a GET every `interval`; the elements are the list at `items` of the answer (the answer itself if it is a list, or the
  *     answer as one element). With `dedupeBy`, an element already seen (by that field) is not given again. It ends after
  *     `maxPolls`, if given.
  *   - `ndjson`: one request whose body is read as it comes, a JSON per line (a feed that does not end).
  *   - `sse`: Server-Sent Events: the `data` of each event, as JSON if it is, else as text.
  *
  * An answer that is not a 2xx fails the stream (with `poll`, after `retries` attempts in a row).
  */
final class HttpSource[F[_]](implicit F: Async[F]) extends StreamSource[F] {

  val descriptor: NodeDescriptor = HttpSource.descriptor

  private lazy val client: HttpClient = HttpClient.newBuilder().connectTimeout(JDuration.ofSeconds(10)).build()

  private def request(p: HttpSource.Params, accept: String, timeout: Option[Long]): HttpRequest = {
    val b = HttpRequest.newBuilder(URI.create(p.url)).header("Accept", accept).GET()
    p.headers.foldLeft(timeout.fold(b)(t => b.timeout(JDuration.ofSeconds(t))))((r, h) => r.header(h._1, h._2)).build()
  }

  private def body(r: HttpRequest): Stream[F, Byte] =
    Stream.eval(F.fromCompletableFuture(F.delay(client.sendAsync(r, HttpResponse.BodyHandlers.ofInputStream())))).flatMap { resp =>
      if (resp.statusCode() / 100 != 2) Stream.eval(F.blocking(resp.body().close())) >> Stream.raiseError[F](new IllegalStateException(s"GET ${r.uri()} answered ${resp.statusCode()}"))
      else fs2.io.readInputStream[F](F.pure[InputStream](resp.body()), 8192, closeAfterUse = true)
    }

  def open(ctx: StreamContext[F]): Stream[F, Elem[F]] =
    HttpSource.params(ctx.params) match {
      case Left(problem) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case Right(p) =>
        val values: Stream[F, Json] = p.mode match {
          case "ndjson" =>
            body(request(p, "application/x-ndjson", None)).through(text.utf8.decode).through(text.lines).map(_.trim).filter(_.nonEmpty).evalMap { l =>
              F.fromEither(io.circe.parser.parse(l).leftMap(e => new IllegalArgumentException(s"a line is not JSON: ${e.message}")))
            }
          case "sse" =>
            body(request(p, "text/event-stream", None)).through(text.utf8.decode).through(text.lines).map(_.stripSuffix("\r"))
              .mapAccumulate(Vector.empty[String]) { (data, line) =>
                if (line.isEmpty) (Vector.empty, Option(data).filter(_.nonEmpty).map(_.mkString("\n")))
                else if (line.startsWith("data:")) (data :+ line.drop(5).stripPrefix(" "), None)
                else (data, None)
              }
              .collect { case (_, Some(d)) => io.circe.parser.parse(d).getOrElse(Json.fromString(d)) }
          case _ =>
            def once: F[List[Json]] =
              F.fromCompletableFuture(F.delay(client.sendAsync(request(p, "application/json", Some(30L)), HttpResponse.BodyHandlers.ofString()))).flatMap { r =>
                if (r.statusCode() / 100 != 2) F.raiseError[List[Json]](new IllegalStateException(s"GET ${p.url} answered ${r.statusCode()}"))
                else
                  F.fromEither(io.circe.parser.parse(r.body()).leftMap(_ => new IllegalArgumentException(s"GET ${p.url} did not answer JSON"))).map { j =>
                    val at = p.items.flatMap(_.get(j)).getOrElse(j)
                    at.asArray.map(_.toList).getOrElse(List(at))
                  }
              }
            def withRetries(n: Int): F[List[Json]] = once.handleErrorWith(e => if (n >= p.retries) F.raiseError(e) else ctx.sleep(2.seconds * (n + 1).toLong) >> withRetries(n + 1))
            val polls = (Stream.eval(withRetries(0)) ++ Stream.repeatEval(ctx.sleep(p.intervalMillis.millis) >> withRetries(0)))
            val limited = p.maxPolls.fold(polls)(n => polls.take(n.toLong))
            limited.mapAccumulate(Set.empty[Json]) { (seen, batch) =>
              p.dedupeBy match {
                case None => (seen, batch)
                case Some(path) =>
                  val fresh = batch.filter(v => path.get(v).forall(k => !seen.contains(k)))
                  // Only the keys of the last polls are kept, so memory does not grow forever.
                  val keys = seen ++ fresh.flatMap(path.get)
                  (if (keys.size > 10000) fresh.flatMap(path.get).toSet else keys, fresh)
              }
            }.flatMap { case (_, b) => Stream.emits(b) }
        }
        Stream.eval(ctx.now).flatMap(at => values.map(Elem.of[F](_, at)))
    }
}

object HttpSource {
  val Kind: String = "stream.source.http"
  val Modes: List[String] = List("poll", "ndjson", "sse")

  final case class Params(url: String, mode: String, headers: Map[String, String], intervalMillis: Long, items: Option[StatePath], dedupeBy: Option[StatePath], maxPolls: Option[Int], retries: Int)

  def params(json: Json): Either[String, Params] = {
    val c = json.hcursor
    def path(field: String) = c.get[Option[String]](field).left.map(_.message).flatMap(_.filter(_.nonEmpty).traverse(StatePath.parse))
    for {
      url <- c.get[String]("url").left.map(_ => "give the url")
      _ <- scala.util.Try(URI.create(url)).toOption.filter(u => u.getScheme == "http" || u.getScheme == "https").toRight(s"'$url' is not an http(s) URL")
      mode <- c.getOrElse[String]("mode")("poll").left.map(_.message).filterOrElse(Modes.contains, s"mode must be one of ${Modes.mkString(", ")}")
      headers <- c.getOrElse[Map[String, String]]("headers")(Map.empty).left.map(_.message)
      interval <- c.getOrElse[String]("interval")("1m").left.map(_.message).flatMap(xplat.flow.nodes.CronNode.duration)
      _ <- Either.cond(interval >= 1000, (), "interval must be at least 1s")
      items <- path("items")
      dedupe <- path("dedupeBy")
      maxPolls <- c.get[Option[Int]]("maxPolls").left.map(_.message)
      retries <- c.getOrElse[Int]("retries")(3).left.map(_.message)
    } yield Params(url, mode, headers, interval, items, dedupe, maxPolls.filter(_ > 0), retries.max(0))
  }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.SourceCategory,
    label = "HTTP",
    description = "Reads an HTTP endpoint as a stream: polling a JSON API every interval, or a feed of NDJSON or Server-Sent Events as it comes.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("url", DataType.Str, description = Some("Such as https://api.example.com/orders?status=new")),
        ConfigSchema.Field("mode", DataType.Str, required = false, default = Some(Json.fromString("poll")), oneOf = Modes.map(Json.fromString)),
        ConfigSchema.Field("headers", DataType.AnyJson, required = false, default = Some(Json.obj())),
        ConfigSchema.Field("interval", DataType.Str, required = false, default = Some(Json.fromString("1m")), description = Some("poll: time between requests, such as 30s")),
        ConfigSchema.Field("items", DataType.Str, required = false, description = Some("poll: path of the list in the answer, such as data.items")),
        ConfigSchema.Field("dedupeBy", DataType.Str, required = false, description = Some("poll: field that identifies an element, so one already seen is not given again")),
        ConfigSchema.Field("maxPolls", DataType.Num, required = false, description = Some("poll: stop after this many requests")),
        ConfigSchema.Field("retries", DataType.Num, required = false, default = Some(Json.fromInt(3)))
      )
    ),
    ports = _ => StreamPorts.output(),
    sideEffects = SideEffects.Read,
    checkParams = p => params(p).left.toOption.toList
  )
}
