package xplat.flow.server

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.http.Passwords

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.Files

/** The whole server: every built-in plugin installs (their kinds, connections and services fit together), and the login guards the API. */
class FlowServerTest extends AnyFreeSpec with Matchers {

  "starts with every built-in plugin, and asks for a login" in {
    val dir = Files.createTempDirectory("flow-server")
    val config = ServerConfig(host = "127.0.0.1", port = 0, dataDir = dir, database = ServerConfig.Database.Memory, examples = false, scalaNodes = false, users = Map("ana" -> Passwords.hash("correct horse", 20000)))
    FlowServer
      .resource[IO](config)
      .use { server =>
        IO.blocking {
          val client = HttpClient.newHttpClient()
          def send(r: HttpRequest.Builder) = client.send(r.build(), HttpResponse.BodyHandlers.ofString())
          val base = s"http://127.0.0.1:${server.address.getPort}"
          send(HttpRequest.newBuilder(URI.create(s"$base/api/catalog"))).statusCode() shouldBe 401
          val login = send(HttpRequest.newBuilder(URI.create(s"$base/api/auth/login")).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString("""{"username":"ana","password":"correct horse"}""")))
          login.statusCode() shouldBe 200
          val cookie = login.headers().firstValue("set-cookie").get().takeWhile(_ != ';')
          val catalog = send(HttpRequest.newBuilder(URI.create(s"$base/api/catalog")).header("Cookie", cookie))
          catalog.statusCode() shouldBe 200
          List("core.await-event", "core.foreach", "vars.set", "kv.incr", "lock.acquire", "data.validate", "crypto.hmac", "notify.email", "storage.s3.put", "stream.source.http", "stream.csv.parse")
            .foreach(k => catalog.body() should include(s""""$k""""))
        }
      }
      .unsafeRunSync()
  }
}
