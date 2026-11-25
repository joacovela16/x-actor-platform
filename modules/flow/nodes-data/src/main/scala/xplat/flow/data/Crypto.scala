package xplat.flow.data

import cats.Monad
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.{Connections, Template}

import java.security.{MessageDigest, SecureRandom}
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

/** What the crypto nodes share: the value they work on, the encodings and the key of a connection. */
object Crypto {

  val Encodings: List[String] = List("hex", "base64", "base64url")

  /** The value: a text with `${state...}` references; a reference to a value that is not a text gives its compact JSON. */
  def value(json: Json, input: NodeInput, field: String = "value"): Either[String, String] =
    json.hcursor.get[String](field).left.map(_ => s"give $field").flatMap(t => Template.resolve(Json.fromString(t), input)).map(j => j.asString.getOrElse(j.noSpaces))

  def valueReads(json: Json, field: String = "value"): List[StateRead] =
    json.hcursor.get[String](field).toOption.toList.flatMap(Template.textReads).map(StateRead(_, DataType.AnyJson))

  def valueProblems(json: Json, field: String = "value"): List[String] =
    json.hcursor.get[String](field).fold(_ => List(s"give $field"), Template.textProblems)

  def encoding(json: Json): Either[String, String] =
    json.hcursor.getOrElse[String]("encoding")("hex").left.map(_.message).filterOrElse(Encodings.contains, s"encoding must be one of ${Encodings.mkString(", ")}")

  def encode(bytes: Array[Byte], encoding: String): String = encoding match {
    case "base64"    => Base64.getEncoder.encodeToString(bytes)
    case "base64url" => Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
    case _           => bytes.map(b => f"${b & 0xff}%02x").mkString
  }

  /** Compares in a time that does not depend on where they differ, so a signature cannot be guessed byte by byte. */
  def same(a: String, b: String): Boolean = MessageDigest.isEqual(a.getBytes("UTF-8"), b.getBytes("UTF-8"))

  def sha256(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)

  /** The secret of a connection of kind `secret` (its `token`). */
  def secret[F[_]: Monad](connections: Connections[F], json: Json): F[Either[String, String]] =
    json.hcursor.get[String]("connection").toOption.filter(_.nonEmpty) match {
      case None => (Left("give the connection with the key, of kind secret"): Either[String, String]).pure[F]
      case Some(name) =>
        connections.resolve(name).map {
          case None                                              => Left(s"there is no connection '$name'")
          case Some(c) => c.secrets.get("token").filter(_.nonEmpty).toRight(s"the connection '$name' has no token (it must be of kind secret)")
        }
    }

  /** AES-256-GCM with a key made from the secret (its SHA-256, so any text works): `iv ++ ciphertext`, in base64. */
  private val random = new SecureRandom

  def encrypt(secret: String, plain: String): String = {
    val iv = new Array[Byte](12)
    random.nextBytes(iv)
    val c = Cipher.getInstance("AES/GCM/NoPadding")
    c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(sha256(secret.getBytes("UTF-8")), "AES"), new GCMParameterSpec(128, iv))
    Base64.getEncoder.encodeToString(iv ++ c.doFinal(plain.getBytes("UTF-8")))
  }

  def decrypt(secret: String, encrypted: String): Either[String, String] =
    scala.util.Try {
      val all = Base64.getDecoder.decode(encrypted.trim)
      val c = Cipher.getInstance("AES/GCM/NoPadding")
      c.init(Cipher.DECRYPT_MODE, new SecretKeySpec(sha256(secret.getBytes("UTF-8")), "AES"), new GCMParameterSpec(128, all.take(12)))
      new String(c.doFinal(all.drop(12)), "UTF-8")
    }.toEither.left.map(_ => "it cannot be decrypted with this key (another key, or the text was changed)")

  val connectionField: ConfigSchema.Field =
    ConfigSchema.Field("connection", DataType.Str, description = Some("Connection of kind secret whose token is the key"))
}
