package xplat.flow.stream

import cats.effect.{Async, Ref, Resource}
import cats.syntax.all._
import fs2.Stream
import io.circe.Json
import xplat.flow.model._

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardCopyOption, StandardOpenOption}
import java.util.{Base64, UUID}

/** Writes the elements of a stream to a file, under the directory of files of the server (`root`): a flow cannot write anywhere
  * else. The path may take values of the state (`uploads/${state.request.params.id}.ndjson`).
  *
  * With `overwrite` it writes to a temporary file next to the target and moves it into place when the stream ends well, so a
  * stream cut halfway (a request that the client drops) leaves the old file, or none. With `append` it adds at the end as it goes.
  *
  * It answers `{path, bytes, count}`: the path relative to the root, to hand to a durable flow that processes the file afterwards.
  */
final class FileSink[F[_]](root: Option[Path])(implicit F: Async[F]) extends StreamSink[F] {

  val descriptor: NodeDescriptor = FileSink.descriptor

  def drain(ctx: StreamContext[F], upstream: Stream[F, Elem[F]]): F[Map[String, Json]] =
    (for {
      dir <- root.toRight("the server has no directory for files")
      p <- FileSink.params(ctx.params)
      relative <- FileSink.relative(p.path, ctx.input.state)
      target <- FileSink.inside(dir, relative)
    } yield (p, relative, target)) match {
      case Left(problem) => F.raiseError(new IllegalArgumentException(problem))
      case Right((p, relative, target)) =>
        val append = p.mode == "append"
        val written = if (append) target else target.resolveSibling(s".${target.getFileName}.${UUID.randomUUID()}.part")
        val options =
          if (append) List(StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)
          else List(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
        val channel = Resource.make(F.blocking { Files.createDirectories(target.getParent); FileChannel.open(written, options: _*) })(c => F.blocking(c.close()))
        def write(c: FileChannel, bytes: Array[Byte]): F[Unit] =
          F.blocking { val b = ByteBuffer.wrap(bytes); while (b.hasRemaining) c.write(b) }

        val run = for {
          totals <- Ref.of[F, (Long, Long)]((0L, 0L))
          _ <- channel.use { c =>
            upstream
              .evalMap { e =>
                FileSink.encode(p.format, e.value) match {
                  case Left(error) => ctx.fail(e, error)
                  case Right(bytes) => write(c, bytes) >> totals.update { case (n, b) => (n + 1, b + bytes.length) } >> e.ack
                }
              }
              .compile
              .drain >> F.blocking(c.force(true))
          }
          _ <- F.unlessA(append)(F.blocking(FileSink.move(written, target)))
          t <- totals.get
        } yield ctx.result(Json.obj("path" -> Json.fromString(relative), "bytes" -> Json.fromLong(t._2), "count" -> Json.fromLong(t._1)))
        // A stream that failed or was cancelled leaves no temporary file behind.
        F.guaranteeCase(run)(outcome => F.unlessA(append || outcome.isSuccess)(F.blocking(Files.deleteIfExists(written)).void))
    }
}

object FileSink {
  val Kind: String = "stream.sink.file"

  val Formats: List[String] = List("lines", "ndjson", "bytes")
  val Modes: List[String] = List("overwrite", "append")

  /** @param format
    *   `lines`: each element as a line of text (a text as it is, anything else as JSON); `ndjson`: each element as JSON in a
    *   line; `bytes`: each element is base64 (what `chunks` of `stream.source.body` gives), written as it decodes.
    */
  final case class Params(path: String, format: String, mode: String)

  def params(json: Json): Either[String, Params] = {
    val c = json.hcursor
    for {
      path <- c.get[String]("path").left.map(_ => "missing field 'path'")
      _ <- Either.cond(path.trim.nonEmpty, (), "the path is empty")
      _ <- Refs.parse(path)
      format <- c.getOrElse[String]("format")("ndjson").left.map(_.message)
      _ <- Either.cond(Formats.contains(format), (), s"unknown format '$format': ${Formats.mkString(", ")}")
      mode <- c.getOrElse[String]("mode")("overwrite").left.map(_.message)
      _ <- Either.cond(Modes.contains(mode), (), s"unknown mode '$mode': ${Modes.mkString(", ")}")
    } yield Params(path, format, mode)
  }

  /** The path with the values of the state in it. */
  def relative(path: String, state: Json): Either[String, String] =
    Refs.resolveText(path, Refs.lookup("state" -> Refs.at(state))).map(j => j.asString.getOrElse(j.noSpaces).trim)

  /** The file under `root`, or why it would be out of it. */
  def inside(root: Path, relative: String): Either[String, Path] = {
    val base = root.toAbsolutePath.normalize
    val candidate = scala.util.Try(base.resolve(relative).normalize).toOption
    candidate match {
      case Some(p) if relative.nonEmpty && !Path.of(relative).isAbsolute && p.startsWith(base) && p != base => Right(p)
      case _ => Left(s"'$relative' is not a path inside the directory of files")
    }
  }

  def encode(format: String, value: Json): Either[String, Array[Byte]] =
    format match {
      case "bytes" =>
        value.asString.toRight("the element is not a base64 text").flatMap(s => scala.util.Try(Base64.getDecoder.decode(s)).toEither.left.map(_ => "the element is not valid base64"))
      case "lines" => Right((value.asString.getOrElse(value.noSpaces) + "\n").getBytes(UTF_8))
      case _       => Right((value.noSpaces + "\n").getBytes(UTF_8))
    }

  private def move(from: Path, to: Path): Unit =
    try Files.move(from, to, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    catch { case _: java.nio.file.AtomicMoveNotSupportedException => Files.move(from, to, StandardCopyOption.REPLACE_EXISTING) }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.SinkCategory,
    label = "File",
    description = "Ends a stream by writing its elements to a file under the server's directory of files. Overwriting, it writes a temporary file and moves it into place at the end, so a cut stream leaves no half file.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("path", DataType.Str, description = Some("Path under the directory of files; may use ${state...}, such as uploads/${state.request.params.id}.ndjson")),
        ConfigSchema.Field("format", DataType.Str, required = false, default = Some(Json.fromString("ndjson")), oneOf = Formats.map(Json.fromString), description = Some("lines: text per line; ndjson: JSON per line; bytes: base64 elements, written as bytes")),
        ConfigSchema.Field("mode", DataType.Str, required = false, default = Some(Json.fromString("overwrite")), oneOf = Modes.map(Json.fromString))
      )
    ),
    sideEffects = SideEffects.Write,
    inputs = _ => StreamPorts.input,
    defaultOutputs = _ => List(OutputDecl("file", StatePath(List("file")), DataType.Obj(Map("path" -> DataType.Str, "bytes" -> DataType.Num, "count" -> DataType.Num)))),
    checkParams = p => params(p).left.toOption.toList
  )
}
