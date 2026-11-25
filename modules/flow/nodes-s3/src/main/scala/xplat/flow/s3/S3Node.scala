package xplat.flow.s3

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{ConnectionKind, Connections, NodeType, Template}

import java.nio.file.{Files, Path}
import java.util.Base64

/** The nodes of an S3 bucket (or MinIO, R2...), with a connection of kind `s3`: `put` (a value of the state, or a file of the
  * directory of files), `get` (into the state, or into a file), `delete` and `list`. Keys may take `${state...}` references.
  */
final class S3Node[F[_]](val descriptor: NodeDescriptor, connections: Connections[F], files: Option[Path])(implicit F: Async[F]) extends NodeType[F] {
  import S3Node._

  private def fail(p: String): F[NodeOutput] = F.pure(NodeOutput.failed(p))

  private def file(input: NodeInput, field: String): Either[String, Option[Path]] =
    text(input, field).flatMap(_.traverse { rel =>
      files.toRight("the server has no directory for files").flatMap { root =>
        val base = root.toAbsolutePath.normalize
        val p = base.resolve(rel).normalize
        if (rel.nonEmpty && !Path.of(rel).isAbsolute && p.startsWith(base) && p != base) Right(p) else Left(s"'$rel' is not a path inside the directory of files")
      }
    })

  def run(input: NodeInput): F[NodeOutput] =
    (input.params.hcursor.get[String]("connection").toOption.filter(_.nonEmpty) match {
      case None       => F.pure(Left("give the connection, of kind s3"))
      case Some(name) => connections.resolve(name).map(_.toRight(s"there is no connection '$name'").flatMap(S3Client.settings))
    }).flatMap {
      case Left(problem) => fail(problem)
      case Right(settings) =>
        val s3 = new S3Client[F](settings, S3Client.client)
        val encoding = input.params.hcursor.get[String]("encoding").getOrElse("json")
        descriptor.kind match {
          case PutKind =>
            (required(input, "key"), file(input, "file")).tupled match {
              case Left(p) => fail(p)
              case Right((key, Some(path))) =>
                F.blocking(Files.readAllBytes(path)).attempt.flatMap {
                  case Left(_)      => fail(s"there is no file '${input.params.hcursor.get[String]("file").getOrElse("")}'")
                  case Right(bytes) => s3.put(key, bytes, contentType(input, "application/octet-stream")).map(done(key, bytes.length))
                }
              case Right((key, None)) =>
                bytesOf(input, encoding) match {
                  case Left(p)              => fail(p)
                  case Right((bytes, type0)) => s3.put(key, bytes, contentType(input, type0)).map(done(key, bytes.length))
                }
            }
          case GetKind =>
            (required(input, "key"), file(input, "toFile")).tupled match {
              case Left(p) => fail(p)
              case Right((key, target)) =>
                s3.get(key).flatMap {
                  case Left(p)        => fail(p)
                  case Right(None)    => F.pure(NodeOutput.via(Missing))
                  case Right(Some(r)) =>
                    target match {
                      case Some(path) =>
                        F.blocking { Files.createDirectories(path.getParent); Files.write(path, r.body) }
                          .as(NodeOutput(Map(Object -> Json.obj("key" -> Json.fromString(key), "file" -> Json.fromString(input.params.hcursor.get[String]("toFile").getOrElse("")), "bytes" -> Json.fromInt(r.body.length))), Found))
                      case None =>
                        decode(r.body, encoding).fold(fail, v => F.pure(NodeOutput(Map(Object -> v), Found)))
                    }
                }
            }
          case DeleteKind => required(input, "key").fold(fail, k => s3.delete(k).map(_.fold(NodeOutput.failed, _ => NodeOutput.ok())))
          case _ =>
            text(input, "prefix").fold(
              fail,
              prefix =>
                s3.list(prefix.getOrElse(""), input.params.hcursor.get[Int]("max").getOrElse(1000).max(1).min(1000)).map(
                  _.fold(NodeOutput.failed, items => NodeOutput.ok(Map(Items -> Json.fromValues(items.map(i => Json.obj("key" -> Json.fromString(i.key), "size" -> Json.fromLong(i.size), "lastModified" -> Json.fromString(i.lastModified)))))))
                )
            )
        }
    }

  private def done(key: String, size: Int)(r: Either[String, String]): NodeOutput =
    r.fold(NodeOutput.failed, etag => NodeOutput.ok(Map(Object -> Json.obj("key" -> Json.fromString(key), "etag" -> Json.fromString(etag), "bytes" -> Json.fromInt(size)))))
}

object S3Node {

  val PutKind = "storage.s3.put"
  val GetKind = "storage.s3.get"
  val DeleteKind = "storage.s3.delete"
  val ListKind = "storage.s3.list"
  val Object = "object"
  val Items = "items"
  val Found = "found"
  val Missing = "missing"
  val Encodings = List("json", "text", "base64")

  def text(input: NodeInput, field: String): Either[String, Option[String]] =
    input.params.hcursor.get[String](field).toOption.filter(_.nonEmpty).traverse(t => Template.resolve(Json.fromString(t), input).map(j => j.asString.getOrElse(j.noSpaces)))

  def required(input: NodeInput, field: String): Either[String, String] = text(input, field).flatMap(_.toRight(s"give $field"))

  private def contentType(input: NodeInput, default: String): String = input.params.hcursor.get[String]("contentType").toOption.filter(_.nonEmpty).getOrElse(default)

  /** The value at `from` as bytes, and its type. */
  def bytesOf(input: NodeInput, encoding: String): Either[String, (Array[Byte], String)] =
    for {
      path <- input.params.hcursor.get[String]("from").left.map(_ => "give from or file").flatMap(StatePath.parse)
      value <- path.get(input.state).toRight(s"'$path' is not in the state")
      out <- encoding match {
        case "text"   => Right((value.asString.getOrElse(value.noSpaces).getBytes("UTF-8"), "text/plain; charset=utf-8"))
        case "base64" => value.asString.toRight(s"'$path' is not a base64 text").flatMap(t => scala.util.Try(Base64.getDecoder.decode(t)).toEither.left.map(_ => s"'$path' is not valid base64")).map(_ -> "application/octet-stream")
        case _        => Right((value.noSpaces.getBytes("UTF-8"), "application/json"))
      }
    } yield out

  def decode(bytes: Array[Byte], encoding: String): Either[String, Json] = encoding match {
    case "text"   => Right(Json.fromString(new String(bytes, "UTF-8")))
    case "base64" => Right(Json.fromString(Base64.getEncoder.encodeToString(bytes)))
    case _        => io.circe.parser.parse(new String(bytes, "UTF-8")).left.map(_ => "the object is not JSON (read it with encoding text or base64)")
  }

  val kind: ConnectionKind = ConnectionKind(
    "s3",
    "S3 bucket",
    ConfigSchema(
      List(
        ConfigSchema.Field("bucket", DataType.Str),
        ConfigSchema.Field("region", DataType.Str, required = false, default = Some(Json.fromString("us-east-1"))),
        ConfigSchema.Field("endpoint", DataType.Str, required = false, description = Some("For MinIO, R2...: such as http://minio:9000; AWS if empty")),
        ConfigSchema.Field("pathStyle", DataType.Bool, required = false, description = Some("bucket in the path instead of the host; the default with an endpoint")),
        ConfigSchema.Field("accessKeyId", DataType.Str),
        ConfigSchema.Field("secretAccessKey", DataType.Str, secret = true)
      )
    )
  )

  private val connection = ConfigSchema.Field("connection", DataType.Str, description = Some("Connection of kind s3"))
  private val key = ConfigSchema.Field("key", DataType.Str, description = Some("The key, such as reports/${state.day}.json"))
  private val encoding = ConfigSchema.Field("encoding", DataType.Str, required = false, default = Some(Json.fromString("json")), oneOf = Encodings.map(Json.fromString), description = Some("How the value is the object: JSON, a text, or base64 bytes"))
  private def reads(fields: String*)(json: Json): List[StateRead] =
    fields.toList.flatMap(f => json.hcursor.get[String](f).toOption).flatMap(Template.textReads).map(StateRead(_, DataType.AnyJson)) ++
      json.hcursor.get[String]("from").toOption.flatMap(t => StatePath.parse(t).toOption).map(StateRead(_, DataType.AnyJson)).toList
  private def problems(fields: String*)(json: Json): List[String] = fields.toList.flatMap(f => json.hcursor.get[String](f).toOption).flatMap(Template.textProblems)
  private val objectOut = (_: Json) => List(OutputDecl(Object, StatePath(List(Object)), DataType.AnyJson))

  val descriptors: List[NodeDescriptor] = List(
    NodeDescriptor(
      PutKind, "Storage/S3", "S3 put", ConfigSchema(List(connection, key, ConfigSchema.Field("from", DataType.Str, required = false, description = Some("Path of the value in the state")), ConfigSchema.Field("file", DataType.Str, required = false, description = Some("Or a file of the directory of files, such as uploads/${state.file.path}")), encoding, ConfigSchema.Field("contentType", DataType.Str, required = false))),
      SideEffects.Write, defaultOutputs = objectOut, reads = reads("key", "file"), checkParams = problems("key", "file"), description = "Uploads a value of the state, or a file, to a bucket. It writes {key, etag, bytes}."
    ),
    NodeDescriptor(
      GetKind, "Storage/S3", "S3 get", ConfigSchema(List(connection, key, encoding, ConfigSchema.Field("toFile", DataType.Str, required = false, description = Some("Write it to this file of the directory of files instead of the state")))),
      SideEffects.Read, ports = _ => List(Port(Found), Port(Missing, writes = Some(Nil))), defaultOutputs = objectOut, reads = reads("key", "toFile"), checkParams = problems("key", "toFile"), description = "Downloads an object into the state, or into a file: found or missing."
    ),
    NodeDescriptor(DeleteKind, "Storage/S3", "S3 delete", ConfigSchema(List(connection, key)), SideEffects.Write, reads = reads("key"), checkParams = problems("key"), description = "Removes an object of a bucket."),
    NodeDescriptor(
      ListKind, "Storage/S3", "S3 list", ConfigSchema(List(connection, ConfigSchema.Field("prefix", DataType.Str, required = false), ConfigSchema.Field("max", DataType.Num, required = false, default = Some(Json.fromInt(1000))))),
      SideEffects.Read, defaultOutputs = _ => List(OutputDecl(Items, StatePath(List(Items)), DataType.ListOf(DataType.AnyJson))), reads = reads("prefix"), checkParams = problems("prefix"), description = "Lists the objects of a bucket under a prefix: [{key, size, lastModified}]."
    )
  )
}
