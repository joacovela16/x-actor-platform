package xplat.flow.data

import cats.Monad
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType}

import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/** The HMAC of a text with the key of a connection, as `signature`. With `expected` it checks a signature instead, the one of a
  * webhook (Stripe, GitHub...): through `valid` or `invalid`, comparing in constant time; a prefix such as `sha256=` is ignored.
  */
final class HmacNode[F[_]: Monad](connections: Connections[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = HmacNode.descriptor

  def run(input: NodeInput): F[NodeOutput] =
    Crypto.secret(connections, input.params).map(_.flatMap(HmacNode.sign(input, _)) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right((signature, None)) => NodeOutput(Map(HmacNode.Signature -> Json.fromString(signature)), HmacNode.Signed)
      case Right((signature, Some(expected))) =>
        val given = expected.trim.split("=", 2) match {
          case Array(prefix, rest) if HmacNode.Algorithms.contains(prefix) || prefix == "v1" => rest
          case _                                                                         => expected.trim
        }
        NodeOutput(Map(HmacNode.Signature -> Json.fromString(signature)), if (Crypto.same(signature.toLowerCase, given.toLowerCase) || Crypto.same(signature, given)) HmacNode.Valid else HmacNode.Invalid)
    })
}

object HmacNode {

  val Kind: String = "crypto.hmac"
  val Signature: String = "signature"
  val Signed: String = Port.Out
  val Valid: String = "valid"
  val Invalid: String = "invalid"
  val Algorithms: Map[String, String] = Map("sha256" -> "HmacSHA256", "sha512" -> "HmacSHA512", "sha1" -> "HmacSHA1")

  private def checks(json: Json): Boolean = json.hcursor.get[String]("expected").toOption.exists(_.trim.nonEmpty)

  def sign(input: NodeInput, key: String): Either[String, (String, Option[String])] =
    for {
      value <- Crypto.value(input.params, input)
      name <- input.params.hcursor.getOrElse[String]("algorithm")("sha256").left.map(_.message)
      algorithm <- Algorithms.get(name).toRight(s"algorithm must be one of ${Algorithms.keys.toList.sorted.mkString(", ")}")
      encoding <- Crypto.encoding(input.params)
      expected <- if (checks(input.params)) Crypto.value(input.params, input, "expected").map(Some(_)) else Right(None)
    } yield {
      val mac = Mac.getInstance(algorithm)
      mac.init(new SecretKeySpec(key.getBytes("UTF-8"), algorithm))
      (Crypto.encode(mac.doFinal(value.getBytes("UTF-8")), encoding), expected)
    }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Crypto",
    label = "HMAC",
    description = "Signs a text with the key of a connection; with expected, checks the signature of a webhook (valid / invalid).",
    config = ConfigSchema(
      List(
        Crypto.connectionField,
        ConfigSchema.Field("value", DataType.Str, description = Some("What is signed, such as ${state.request.rawBody}")),
        ConfigSchema.Field("expected", DataType.Str, required = false, description = Some("The signature to check, such as ${state.request.headers.x-hub-signature-256}")),
        ConfigSchema.Field("algorithm", DataType.Str, required = false, default = Some(Json.fromString("sha256")), oneOf = Algorithms.keys.toList.sorted.map(Json.fromString)),
        ConfigSchema.Field("encoding", DataType.Str, required = false, default = Some(Json.fromString("hex")), oneOf = Crypto.Encodings.map(Json.fromString))
      )
    ),
    sideEffects = SideEffects.Pure,
    ports = json => if (checks(json)) List(Port(Valid), Port(Invalid)) else List(Port(Signed)),
    defaultOutputs = _ => List(OutputDecl(Signature, StatePath(List(Signature)), DataType.Str)),
    reads = json => Crypto.valueReads(json) ++ (if (checks(json)) Crypto.valueReads(json, "expected") else Nil),
    checkParams = json => Crypto.valueProblems(json) ++ (if (checks(json)) Crypto.valueProblems(json, "expected") else Nil) ++ Crypto.encoding(json).left.toOption
  )
}
