package xplat.flow.data

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.NodeType

import java.security.MessageDigest

/** The hash of a text (`sha256`, `sha512`, `sha1`, `md5`), in hex or base64, as `hash`: a key for deduplicating, a checksum. */
final class HashNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = HashNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = HashNode.evaluate(input).pure[F]
}

object HashNode {

  val Kind: String = "crypto.hash"
  val Hash: String = "hash"
  val Algorithms: Map[String, String] = Map("sha256" -> "SHA-256", "sha512" -> "SHA-512", "sha1" -> "SHA-1", "md5" -> "MD5")

  def algorithm(json: Json): Either[String, String] =
    json.hcursor.getOrElse[String]("algorithm")("sha256").left.map(_.message).flatMap(a => Algorithms.get(a).toRight(s"algorithm must be one of ${Algorithms.keys.toList.sorted.mkString(", ")}"))

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Crypto",
    label = "Hash",
    description = "The hash of a text (sha256, sha512, sha1, md5), in hex or base64.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("value", DataType.Str, description = Some("The text, such as ${state.order.id}; a value that is not a text is taken as its JSON")),
        ConfigSchema.Field("algorithm", DataType.Str, required = false, default = Some(Json.fromString("sha256")), oneOf = Algorithms.keys.toList.sorted.map(Json.fromString)),
        ConfigSchema.Field("encoding", DataType.Str, required = false, default = Some(Json.fromString("hex")), oneOf = Crypto.Encodings.map(Json.fromString))
      )
    ),
    sideEffects = SideEffects.Pure,
    defaultOutputs = _ => List(OutputDecl(Hash, StatePath(List(Hash)), DataType.Str)),
    reads = json => Crypto.valueReads(json),
    checkParams = json => Crypto.valueProblems(json) ++ algorithm(json).left.toOption ++ Crypto.encoding(json).left.toOption
  )

  def evaluate(input: NodeInput): NodeOutput =
    (for {
      value <- Crypto.value(input.params, input)
      algorithm <- algorithm(input.params)
      encoding <- Crypto.encoding(input.params)
    } yield Crypto.encode(MessageDigest.getInstance(algorithm).digest(value.getBytes("UTF-8")), encoding)) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(hash)   => NodeOutput.ok(Map(Hash -> Json.fromString(hash)))
    }
}
