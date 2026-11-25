package xplat.flow.s3

import cats.effect.Async
import cats.syntax.all._
import xplat.flow.nodes.Connections

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration => JDuration}

/** The calls of S3 that the nodes make, over the HTTP client of the JDK, signed with [[SigV4]]. */
final class S3Client[F[_]](settings: S3Client.Settings, client: HttpClient)(implicit F: Async[F]) {
  import S3Client._

  private def call(method: String, key: String, params: List[(String, String)] = Nil, body: Array[Byte] = Array.emptyByteArray, headers: Map[String, String] = Map.empty): F[Response] = {
    val base = URI.create(settings.endpoint)
    val (host, path) =
      if (settings.pathStyle) (base.getAuthority, s"${base.getPath.stripSuffix("/")}/${settings.bucket}/$key")
      else (s"${settings.bucket}.${base.getAuthority}", s"${base.getPath.stripSuffix("/")}/$key")
    val signed = SigV4.sign(method, host, path, params, headers, body, settings.region, settings.accessKey, settings.secretKey)
    val q = if (params.isEmpty) "" else "?" + SigV4.query(params)
    val uri = URI.create(s"${base.getScheme}://$host${SigV4.encode(path, path = true)}$q")
    val publisher = if (body.isEmpty) HttpRequest.BodyPublishers.noBody() else HttpRequest.BodyPublishers.ofByteArray(body)
    val request = (headers ++ signed).foldLeft(HttpRequest.newBuilder(uri).timeout(JDuration.ofSeconds(60)))((b, h) => b.header(h._1, h._2)).method(method, publisher).build()
    F.fromCompletableFuture(F.delay(client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()))).map { r =>
      Response(r.statusCode(), r.body(), r.headers().firstValue("content-type").orElse(""), r.headers().firstValue("etag").orElse("").replace("\"", ""))
    }
  }

  private def ok(what: String, r: Response): Either[String, Response] =
    if (r.status / 100 == 2) Right(r) else Left(s"$what answered ${r.status}: ${tag(new String(r.body, "UTF-8"), "Message").getOrElse(new String(r.body, "UTF-8").take(200))}")

  def put(key: String, bytes: Array[Byte], contentType: String): F[Either[String, String]] =
    call("PUT", key, body = bytes, headers = Map("content-type" -> contentType)).map(r => ok(s"PUT $key", r).map(_.etag))

  /** Nothing if it is not there. */
  def get(key: String): F[Either[String, Option[Response]]] =
    call("GET", key).map(r => if (r.status == 404) Right(None) else ok(s"GET $key", r).map(Some(_)))

  def delete(key: String): F[Either[String, Unit]] = call("DELETE", key).map(r => ok(s"DELETE $key", r).void)

  def list(prefix: String, max: Int): F[Either[String, List[Item]]] =
    call("GET", "", List("list-type" -> "2", "prefix" -> prefix, "max-keys" -> max.toString)).map { r =>
      ok("LIST", r).map { x =>
        val xml = new String(x.body, "UTF-8")
        "(?s)<Contents>(.*?)</Contents>".r.findAllMatchIn(xml).map(_.group(1)).toList.map { c =>
          Item(tag(c, "Key").map(unescape).getOrElse(""), tag(c, "Size").flatMap(_.toLongOption).getOrElse(0L), tag(c, "LastModified").getOrElse(""))
        }
      }
    }
}

object S3Client {

  final case class Settings(endpoint: String, region: String, bucket: String, accessKey: String, secretKey: String, pathStyle: Boolean)
  final case class Response(status: Int, body: Array[Byte], contentType: String, etag: String)
  final case class Item(key: String, size: Long, lastModified: String)

  private def tag(xml: String, name: String): Option[String] = s"(?s)<$name>(.*?)</$name>".r.findFirstMatchIn(xml).map(_.group(1))
  private def unescape(t: String): String = t.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&")

  lazy val client: HttpClient = HttpClient.newBuilder().connectTimeout(JDuration.ofSeconds(10)).build()

  def settings(c: Connections.Resolved): Either[String, Settings] =
    for {
      bucket <- c.text("bucket").toRight(s"the connection '${c.name}' has no bucket")
      access <- c.text("accessKeyId").toRight(s"the connection '${c.name}' has no accessKeyId")
      secret <- c.secrets.get("secretAccessKey").filter(_.nonEmpty).toRight(s"the connection '${c.name}' has no secretAccessKey")
      region = c.text("region").getOrElse("us-east-1")
      endpoint = c.text("endpoint").getOrElse(s"https://s3.$region.amazonaws.com")
      _ <- scala.util.Try(URI.create(endpoint)).toOption.filter(u => u.getScheme == "https" || u.getScheme == "http").toRight(s"'$endpoint' is not an http(s) URL")
    } yield Settings(endpoint.stripSuffix("/"), region, bucket, access, secret, c.params.hcursor.get[Boolean]("pathStyle").getOrElse(c.text("endpoint").isDefined))
}
