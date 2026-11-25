package xplat.flow.data

import cats.Monad
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, NodeType}

/** Encrypts a value with the key of a connection (AES-256-GCM, which detects a text that was changed) or decrypts it. Encrypting
  * takes the value as JSON and writes a base64 text, `encrypted`; decrypting gives the value back, `decrypted`.
  */
final class CipherNode[F[_]: Monad](connections: Connections[F], encrypting: Boolean) extends NodeType[F] {

  val descriptor: NodeDescriptor = if (encrypting) CipherNode.encrypt else CipherNode.decrypt

  def run(input: NodeInput): F[NodeOutput] =
    Crypto.secret(connections, input.params).map { key =>
      (for {
        k <- key
        path <- CipherNode.from(input.params)
        value <- path.get(input.state).toRight(s"'$path' is not in the state")
        out <-
          if (encrypting) Right(CipherNode.Encrypted -> Json.fromString(Crypto.encrypt(k, value.noSpaces)))
          else
            value.asString.toRight(s"'$path' is not a text").flatMap(Crypto.decrypt(k, _)).flatMap(t => io.circe.parser.parse(t).left.map(_ => "what was decrypted is not JSON")).map(CipherNode.Decrypted -> _)
      } yield out) match {
        case Left(problem) => NodeOutput.failed(problem)
        case Right(v)      => NodeOutput.ok(Map(v))
      }
    }
}

object CipherNode {

  val Encrypted: String = "encrypted"
  val Decrypted: String = "decrypted"

  def from(json: Json): Either[String, StatePath] = json.hcursor.get[String]("from").left.map(_ => "give from, the path of the value").flatMap(StatePath.parse)

  private def describe(kind: String, label: String, description: String, output: OutputDecl): NodeDescriptor =
    NodeDescriptor(
      kind = kind,
      category = "Crypto",
      label = label,
      description = description,
      config = ConfigSchema(List(Crypto.connectionField, ConfigSchema.Field("from", DataType.Str, description = Some("Path of the value in the state")))),
      sideEffects = SideEffects.Pure,
      defaultOutputs = _ => List(output),
      reads = json => from(json).toOption.map(StateRead(_, DataType.AnyJson)).toList,
      checkParams = json => from(json).left.toOption.toList
    )

  val encrypt: NodeDescriptor =
    describe("crypto.encrypt", "Encrypt", "Encrypts a value with the key of a connection (AES-256-GCM), as a base64 text.", OutputDecl(Encrypted, StatePath(List(Encrypted)), DataType.Str))

  val decrypt: NodeDescriptor =
    describe("crypto.decrypt", "Decrypt", "Decrypts what crypto.encrypt made with the same key, and gives the value back.", OutputDecl(Decrypted, StatePath(List(Decrypted)), DataType.AnyJson))
}
