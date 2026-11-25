package xplat.flow.stream

import cats.effect.{Async, Temporal}
import cats.syntax.flatMap._
import fs2.{Stream, text}
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{RequestBody, RunScope}

import java.util.Base64

/** The body of the HTTP request that an ephemeral flow is serving, read as it arrives. The `core.http-in` node keeps it unread
  * (`body: stream`), so the nodes before this one (authenticating, checking permissions) run before the client's bytes are read.
  *
  * It is read once: by one node of this kind, whose output can go to several branches; each element reaches all of them, and the
  * slowest sets the pace. With a body that is not a stream (one given by hand, in a test from the editor) it reads the value
  * itself: a list gives its items, a text is split as the format says.
  */
final class BodySource[F[_]](implicit F: Async[F]) extends StreamSource[F] {

  val descriptor: NodeDescriptor = BodySource.descriptor

  def open(ctx: StreamContext[F]): Stream[F, Elem[F]] =
    BodySource.params(ctx.params) match {
      case Left(problem) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case Right(p) =>
        val elements: Stream[F, Json] = p.path.get(ctx.input.state) match {
          case Some(v) if RequestBody.isHandle(v) =>
            // The body is in the container of the run: the request put it there, unread.
            val taken: F[Either[String, RequestBody[F]]] = ctx.scope match {
              case None => F.pure(Left("the body of the request is read only in the run that serves it"))
              case Some(scope) =>
                RunScope.find(scope, RunScope.RequestBody[F]).flatMap {
                  case Left(_)     => F.pure(Left("the run has no request body: set 'body' to 'stream' in its HTTP in node"))
                  case Right(once) => once.take
                }
            }
            Stream.eval(taken).flatMap {
              case Left(problem) => Stream.raiseError[F](new IllegalStateException(problem))
              case Right(body)   => BodySource.decode(p, body.bytes)
            }
          case Some(v) if v.isArray => Stream.emits(v.asArray.get)
          case Some(v) if v.isString => BodySource.decode(p, Stream.emits(v.asString.get.getBytes("UTF-8").toSeq).covary[F])
          case Some(v) if v.isNull  => Stream.empty
          case Some(v)              => Stream.emit(v)
          case None                 => Stream.empty
        }
        Stream.eval(ctx.now).flatMap(at => elements.map(Elem.of[F](_, at)))
    }
}

object BodySource {
  val Kind: String = "stream.source.body"

  val Formats: List[String] = List("lines", "ndjson", "chunks")

  /** @param path
    *   where the body is in the state: `request.body`, what `core.http-in` writes.
    * @param format
    *   `lines` gives each line as a text; `ndjson` each line as JSON (a line that is not JSON fails the stream); `chunks` pieces
    *   of `chunkSize` bytes, in base64.
    */
  final case class Params(path: StatePath, format: String, chunkSize: Int)

  val DefaultPath: String = "request.body"

  def params(json: Json): Either[String, Params] = {
    val c = json.hcursor
    for {
      text <- c.getOrElse[String]("path")(DefaultPath).left.map(_.message)
      path <- StreamPorts.path(if (text.trim.isEmpty) DefaultPath else text)
      format <- c.getOrElse[String]("format")("lines").left.map(_.message)
      _ <- Either.cond(Formats.contains(format), (), s"unknown format '$format': ${Formats.mkString(", ")}")
      size <- c.getOrElse[Int]("chunkSize")(64 * 1024).left.map(_.message)
      _ <- Either.cond(size > 0, (), "chunkSize must be positive")
    } yield Params(path, format, size)
  }

  def decode[F[_]](p: Params, bytes: Stream[F, Byte])(implicit F: Temporal[F]): Stream[F, Json] =
    p.format match {
      case "chunks" =>
        bytes.chunkN(p.chunkSize).map(c => Json.fromString(Base64.getEncoder.encodeToString(c.toArray)))
      case format =>
        val lines = bytes.through(text.utf8.decode).through(text.lines).map(_.stripSuffix("\r")).filter(_.nonEmpty)
        if (format == "lines") lines.map(Json.fromString)
        else
          lines.zipWithIndex.evalMap { case (line, i) =>
            io.circe.parser.parse(line) match {
              case Right(j) => F.pure(j)
              case Left(e)  => F.raiseError[Json](new IllegalArgumentException(s"line ${i + 1} of the body is not JSON: ${e.message}"))
            }
          }
    }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.SourceCategory,
    label = "Request body",
    description = "Reads the body of the request that an ephemeral flow serves, as it arrives (its HTTP in node keeps it unread, with body: stream). It can be read once: connect its output to every branch that needs it.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("path", DataType.Str, required = false, default = Some(Json.fromString(DefaultPath)), description = Some("Where the body is in the state")),
        ConfigSchema.Field("format", DataType.Str, required = false, default = Some(Json.fromString("lines")), oneOf = Formats.map(Json.fromString), description = Some("lines: each line a text; ndjson: each line a JSON; chunks: pieces of bytes in base64")),
        ConfigSchema.Field("chunkSize", DataType.Num, required = false, default = Some(Json.fromInt(64 * 1024)), description = Some("Bytes per element, with chunks"))
      )
    ),
    ports = _ => StreamPorts.output(),
    durability = Durability.Ephemeral,
    consumes = p => params(p).toOption.map(_.path).toList,
    checkParams = p => params(p).left.toOption.toList
  )
}
