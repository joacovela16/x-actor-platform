package xplat.flow.http

import java.security.{MessageDigest, SecureRandom}
import java.util.Base64
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.PBEKeySpec

/** Password hashes as the server keeps them: `pbkdf2-sha256$<iterations>$<salt base64>$<hash base64>`. The password is never kept. */
object Passwords {

  val Iterations: Int = 210000
  private val random = new SecureRandom

  private def derive(password: String, salt: Array[Byte], iterations: Int): Array[Byte] =
    SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(new PBEKeySpec(password.toCharArray, salt, iterations, 256)).getEncoded

  def hash(password: String, iterations: Int = Iterations): String = {
    val salt = new Array[Byte](16)
    random.nextBytes(salt)
    val b64 = Base64.getEncoder
    s"pbkdf2-sha256$$$iterations$$${b64.encodeToString(salt)}$$${b64.encodeToString(derive(password, salt, iterations))}"
  }

  /** Whether the hash is well formed, so a mistake in the configuration is found at the start. */
  def valid(hash: String): Boolean = parts(hash).isDefined

  private def parts(hash: String): Option[(Int, Array[Byte], Array[Byte])] =
    hash.split('$') match {
      case Array("pbkdf2-sha256", it, salt, h) =>
        scala.util.Try((it.toInt, Base64.getDecoder.decode(salt), Base64.getDecoder.decode(h))).toOption.filter(p => p._1 >= 10000 && p._2.length >= 8 && p._3.length == 32)
      case _ => None
    }

  def verify(password: String, hash: String): Boolean =
    parts(hash).exists { case (it, salt, expected) => MessageDigest.isEqual(derive(password, salt, it), expected) }

  /** A hash to compare with when the user does not exist, so the answer takes the same time and does not tell users apart. */
  lazy val decoy: String = hash(java.util.UUID.randomUUID().toString)
}
