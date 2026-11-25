package xplat.flow.stream

import cats.effect.Async
import fs2.Stream
import fs2.io.file.{Files, Path => FPath}
import io.circe.Json
import xplat.flow.model._

import java.nio.file.{Files => JFiles, Path}

/** Reads a file of the directory of files of the server (`root`), as it goes: what `stream.sink.file` wrote, or a file that an
  * upload left. The path may take values of the state (`uploads/${state.file.path}`); a path outside the root is refused. The
  * formats are those of the request body: `lines`, `ndjson` or `chunks` of bytes in base64.
  */
final class FileSource[F[_]](root: Option[Path])(implicit F: Async[F]) extends StreamSource[F] {

  val descriptor: NodeDescriptor = FileSource.descriptor

  def open(ctx: StreamContext[F]): Stream[F, Elem[F]] =
    (for {
      dir <- root.toRight("the server has no directory for files")
      p <- FileSource.params(ctx.params)
      relative <- FileSink.relative(p.path, ctx.input.state)
      target <- FileSink.inside(dir, relative)
    } yield (p, relative, target)) match {
      case Left(problem) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case Right((p, relative, target)) =>
        Stream.eval(F.blocking(JFiles.isRegularFile(target))).flatMap {
          case false => Stream.raiseError[F](new IllegalArgumentException(s"there is no file '$relative'"))
          case true =>
            val bytes = Files.forAsync[F].readAll(FPath.fromNioPath(target))
            Stream.eval(ctx.now).flatMap(at => BodySource.decode(BodySource.Params(StatePath(Nil), p.format, p.chunkSize), bytes).map(Elem.of[F](_, at)))
        }
    }
}

object FileSource {
  val Kind: String = "stream.source.file"

  final case class Params(path: String, format: String, chunkSize: Int)

  def params(json: Json): Either[String, Params] = {
    val c = json.hcursor
    for {
      path <- c.get[String]("path").left.map(_ => "give the path of the file")
      _ <- Either.cond(path.trim.nonEmpty, (), "give the path of the file")
      format <- c.getOrElse[String]("format")("lines").left.map(_.message)
      _ <- Either.cond(BodySource.Formats.contains(format), (), s"unknown format '$format': ${BodySource.Formats.mkString(", ")}")
      size <- c.getOrElse[Int]("chunkSize")(64 * 1024).left.map(_.message)
      _ <- Either.cond(size > 0, (), "chunkSize must be positive")
    } yield Params(path, format, size)
  }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.SourceCategory,
    label = "File",
    description = "Reads a file of the directory of files of the server as it goes: each line, each line as JSON, or pieces of bytes.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("path", DataType.Str, description = Some("Path under the directory of files, such as uploads/${state.file.path}")),
        ConfigSchema.Field("format", DataType.Str, required = false, default = Some(Json.fromString("lines")), oneOf = BodySource.Formats.map(Json.fromString), description = Some("lines: each line a text; ndjson: each line a JSON; chunks: pieces of bytes in base64")),
        ConfigSchema.Field("chunkSize", DataType.Num, required = false, default = Some(Json.fromInt(64 * 1024)), description = Some("Bytes per element, with chunks"))
      )
    ),
    ports = _ => StreamPorts.output(),
    sideEffects = SideEffects.Read,
    reads = p => params(p).toOption.toList.flatMap(x => xplat.flow.nodes.Template.textReads(x.path)).map(StateRead(_, DataType.AnyJson)),
    checkParams = p => params(p).left.toOption.toList
  )
}
