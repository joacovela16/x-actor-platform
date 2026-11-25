package xplat.flow.s3

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/** AWS Signature Version 4 for S3 (and what speaks its API: MinIO, Cloudflare R2, Backblaze B2...). */
object SigV4 {

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString
  def sha256(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)
  private def hmac(key: Array[Byte], data: String): Array[Byte] = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(key, "HmacSHA256"))
    mac.doFinal(data.getBytes(UTF_8))
  }

  /** RFC 3986, as AWS wants it; `/` kept in a path. */
  def encode(text: String, path: Boolean = false): String = {
    val e = URLEncoder.encode(text, UTF_8).replace("+", "%20").replace("*", "%2A").replace("%7E", "~")
    if (path) e.replace("%2F", "/") else e
  }

  def query(params: List[(String, String)]): String = params.map { case (k, v) => encode(k) -> encode(v) }.sorted.map { case (k, v) => s"$k=$v" }.mkString("&")

  /** The headers to add to the request: `x-amz-date`, `x-amz-content-sha256` and `Authorization`. */
  def sign(method: String, host: String, path: String, params: List[(String, String)], headers: Map[String, String], payload: Array[Byte], region: String, accessKey: String, secretKey: String, now: ZonedDateTime = ZonedDateTime.now(ZoneOffset.UTC)): Map[String, String] = {
    val amzDate = now.format(DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'"))
    val date = amzDate.take(8)
    val payloadHash = hex(sha256(payload))
    val all = (headers.map { case (k, v) => k.toLowerCase -> v.trim } ++ Map("host" -> host, "x-amz-date" -> amzDate, "x-amz-content-sha256" -> payloadHash)).toList.sorted
    val signed = all.map(_._1).mkString(";")
    val canonical = List(method, encode(path, path = true), query(params), all.map { case (k, v) => s"$k:$v\n" }.mkString, signed, payloadHash).mkString("\n")
    val scope = s"$date/$region/s3/aws4_request"
    val toSign = List("AWS4-HMAC-SHA256", amzDate, scope, hex(sha256(canonical.getBytes(UTF_8)))).mkString("\n")
    val key = List(region, "s3", "aws4_request").foldLeft(hmac(("AWS4" + secretKey).getBytes(UTF_8), date))(hmac)
    Map(
      "x-amz-date" -> amzDate,
      "x-amz-content-sha256" -> payloadHash,
      "Authorization" -> s"AWS4-HMAC-SHA256 Credential=$accessKey/$scope, SignedHeaders=$signed, Signature=${hex(hmac(key, toSign))}"
    )
  }
}
