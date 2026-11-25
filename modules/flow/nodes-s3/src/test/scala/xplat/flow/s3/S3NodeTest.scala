package xplat.flow.s3

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.sun.net.httpserver.HttpServer
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._
import xplat.flow.nodes.Connections

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{ZoneOffset, ZonedDateTime}
import java.util.concurrent.ConcurrentHashMap

class S3NodeTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)

  "SigV4 gives the signature of the example of AWS (GET object with a range)" in {
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html, example "GET Object".
    val h = SigV4.sign(
      "GET", "examplebucket.s3.amazonaws.com", "/test.txt", Nil, Map("Range" -> "bytes=0-9"), Array.emptyByteArray, "us-east-1",
      "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", ZonedDateTime.of(2013, 5, 24, 0, 0, 0, 0, ZoneOffset.UTC)
    )
    h("Authorization") shouldBe "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
  }

  /** A bucket in memory that answers as S3 with path style. */
  private def withBucket[A](f: Connections[IO] => A): A = {
    val objects = new ConcurrentHashMap[String, Array[Byte]]()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", ex => {
      ex.getRequestHeaders.getFirst("Authorization") should startWith("AWS4-HMAC-SHA256 Credential=AK/")
      val key = ex.getRequestURI.getPath.stripPrefix("/bkt/").stripPrefix("/bkt")
      val (status, body) = ex.getRequestMethod match {
        case "PUT"    => objects.put(key, ex.getRequestBody.readAllBytes()); ex.getResponseHeaders.add("ETag", "\"e1\""); (200, Array.emptyByteArray)
        case "DELETE" => objects.remove(key); (204, Array.emptyByteArray)
        case "GET" if key.isEmpty =>
          val prefix = Option(ex.getRequestURI.getQuery).toList.flatMap(_.split('&')).find(_.startsWith("prefix=")).map(_.drop(7)).getOrElse("")
          import scala.jdk.CollectionConverters._
          val items = objects.asScala.toList.filter(_._1.startsWith(prefix)).sortBy(_._1).map { case (k, v) => s"<Contents><Key>$k</Key><Size>${v.length}</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>" }
          (200, s"<ListBucketResult>${items.mkString}</ListBucketResult>".getBytes(UTF_8))
        case _ => Option(objects.get(key)).fold((404, "<Error><Message>no</Message></Error>".getBytes(UTF_8)))(b => (200, b))
      }
      ex.sendResponseHeaders(status, if (body.isEmpty) -1 else body.length.toLong)
      if (body.nonEmpty) ex.getResponseBody.write(body)
      ex.close()
    })
    server.start()
    val conn = Connections.Resolved("s3", "s3", json(s"""{"bucket":"bkt","endpoint":"http://127.0.0.1:${server.getAddress.getPort}","accessKeyId":"AK"}"""), Map("secretAccessKey" -> "SK"))
    try f(name => IO.pure(Some(conn).filter(_ => name == "s3")))
    finally server.stop(0)
  }

  "put, get, list and delete, with the state and with files" in withBucket { conns =>
    val root = Files.createTempDirectory("files")
    Files.writeString(root.resolve("up.csv"), "a,b\n")
    val nodes = S3Node.descriptors.map(d => d.kind -> new S3Node[IO](d, conns, Some(root))).toMap
    def run(kind: String, params: String, state: String = "{}") = nodes(kind).run(NodeInput(json(params), json(state))).unsafeRunSync()

    run(S3Node.PutKind, """{"connection":"s3","key":"r/${state.day}.json","from":"report"}""", """{"day":"d1","report":{"n":1}}""").values(S3Node.Object) shouldBe json("""{"key":"r/d1.json","etag":"e1","bytes":7}""")
    run(S3Node.PutKind, """{"connection":"s3","key":"r/up.csv","file":"up.csv"}""").error shouldBe None
    run(S3Node.GetKind, """{"connection":"s3","key":"r/d1.json"}""").values(S3Node.Object) shouldBe json("""{"n":1}""")
    run(S3Node.GetKind, """{"connection":"s3","key":"r/up.csv","toFile":"down/up.csv"}""").port shouldBe S3Node.Found
    Files.readString(root.resolve("down/up.csv")) shouldBe "a,b\n"
    run(S3Node.ListKind, """{"connection":"s3","prefix":"r/"}""").values(S3Node.Items).asArray.get.map(_.hcursor.get[String]("key").toOption.get) shouldBe Vector("r/d1.json", "r/up.csv")
    run(S3Node.DeleteKind, """{"connection":"s3","key":"r/d1.json"}""").error shouldBe None
    run(S3Node.GetKind, """{"connection":"s3","key":"r/d1.json"}""").port shouldBe S3Node.Missing
    run(S3Node.PutKind, """{"connection":"s3","key":"x","file":"../etc/passwd"}""").failed shouldBe true
  }
}
