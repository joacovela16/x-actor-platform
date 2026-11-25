package xplat.flow.notify

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, Template}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration => JDuration}
import scala.concurrent.duration._

/** What the nodes of `notify` share. */
object Notify {

  lazy val client: HttpClient = HttpClient.newBuilder().connectTimeout(JDuration.ofSeconds(10)).build()

  /** A text field with `${state...}` references; a reference to a value that is not a text gives its JSON. */
  def text(input: NodeInput, field: String): Either[String, Option[String]] =
    input.params.hcursor.get[String](field).toOption.filter(_.nonEmpty) match {
      case None    => Right(None)
      case Some(t) => Template.resolve(Json.fromString(t), input).map(j => Some(j.asString.getOrElse(j.noSpaces)))
    }

  def required(input: NodeInput, field: String): Either[String, String] = text(input, field).flatMap(_.toRight(s"give $field"))

  /** A list of addresses: a text with commas, or a reference to a list. */
  def addresses(input: NodeInput, field: String): Either[String, List[String]] =
    input.params.hcursor.get[String](field).toOption.filter(_.nonEmpty) match {
      case None => Right(Nil)
      case Some(t) =>
        Template.resolve(Json.fromString(t), input).map { j =>
          j.asArray.map(_.toList.flatMap(_.asString)).getOrElse(j.asString.getOrElse(j.noSpaces).split(',').toList).map(_.trim).filter(_.nonEmpty)
        }
    }

  def templateReads(json: Json, fields: String*): List[StateRead] =
    fields.toList.flatMap(f => json.hcursor.get[String](f).toOption).flatMap(Template.textReads).map(StateRead(_, DataType.AnyJson))

  def templateProblems(json: Json, fields: String*): List[String] =
    fields.toList.flatMap(f => json.hcursor.get[String](f).toOption).flatMap(Template.textProblems)

  def connection[F[_]](connections: Connections[F], input: NodeInput, kind: String)(implicit F: Async[F]): F[Either[String, Connections.Resolved]] =
    input.params.hcursor.get[String]("connection").toOption.filter(_.nonEmpty) match {
      case None => F.pure(Left("give the connection"))
      case Some(name) =>
        connections.resolve(name).map {
          case None                         => Left(s"there is no connection '$name'")
          case Some(c) if c.kind != kind    => Left(s"the connection '$name' is of kind ${c.kind}, not $kind")
          case Some(c)                      => Right(c)
        }
    }

  final case class Answer(status: Int, body: String)

  /** Sends it, again after 1 s, 2 s, 4 s... (`retries` times) when it fails or answers 429 or 5xx. */
  def send[F[_]](request: HttpRequest, retries: Int)(implicit F: Async[F]): F[Either[String, Answer]] = {
    def attempt(n: Int): F[Either[String, Answer]] =
      F.fromCompletableFuture(F.delay(client.sendAsync(request, HttpResponse.BodyHandlers.ofString()))).attempt.flatMap { r =>
        val outcome: Either[String, Answer] = r.leftMap(e => Option(e.getMessage).getOrElse(e.toString)).map(x => Answer(x.statusCode(), x.body()))
        val again = outcome.fold(_ => true, a => a.status == 429 || a.status >= 500)
        if (again && n < retries) F.sleep((1L << n).seconds) >> attempt(n + 1) else F.pure(outcome)
      }
    attempt(0)
  }

  def post(url: String, body: String, headers: Map[String, String], timeoutSeconds: Long = 30): Either[String, HttpRequest] =
    scala.util.Try(URI.create(url)).toEither.leftMap(_ => s"'$url' is not a URL").filterOrElse(u => u.getScheme == "https" || u.getScheme == "http", s"'$url' is not an http(s) URL").map { uri =>
      headers.foldLeft(HttpRequest.newBuilder(uri).timeout(JDuration.ofSeconds(timeoutSeconds)).header("Content-Type", "application/json"))((b, h) => b.header(h._1, h._2)).POST(HttpRequest.BodyPublishers.ofString(body)).build()
    }
}
