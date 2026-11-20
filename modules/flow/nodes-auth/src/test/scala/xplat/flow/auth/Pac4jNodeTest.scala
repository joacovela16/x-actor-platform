package xplat.flow.auth

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import com.nimbusds.jose.crypto.MACSigner
import com.nimbusds.jose.{JWSAlgorithm, JWSHeader}
import com.nimbusds.jwt.{JWTClaimsSet, SignedJWT}
import io.circe.Json
import io.circe.syntax._
import org.scalatest.freespec.AsyncFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model.NodeInput
import xplat.flow.nodes.Connections

import java.util.Date
import scala.jdk.CollectionConverters._

class Pac4jNodeTest extends AsyncFreeSpec with AsyncIOSpec with Matchers {

  private val secret = "a-secret-of-at-least-thirty-two-bytes!!"

  private def token(secretKey: String = secret, expiresInMs: Long = 60000, issuer: String = "https://issuer", roles: List[String] = List("admin")): String = {
    val claims = new JWTClaimsSet.Builder()
      .subject("ana")
      .issuer(issuer)
      .audience("api")
      .expirationTime(new Date(System.currentTimeMillis() + expiresInMs))
      .claim("realm_access", Map("roles" -> roles.asJava).asJava)
      .build()
    val jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims)
    jwt.sign(new MACSigner(secretKey))
    jwt.serialize()
  }

  private val connections: Connections[IO] = (name: String) =>
    IO.pure(
      Option.when(name == "idp")(
        Connections.Resolved(
          "idp",
          "auth.jwt",
          Json.obj("issuer" -> "https://issuer".asJson, "audience" -> "api".asJson, "rolesClaim" -> "realm_access.roles".asJson),
          Map("secret" -> secret)
        )
      )
    )

  private def run(header: Option[String]): IO[xplat.flow.model.NodeOutput] =
    JwtVerifier.Cache.make[IO]().flatMap { cache =>
      val node = new Pac4jNode[IO](connections, cache)
      val state = Json.obj("request" -> Json.obj("headers" -> Json.fromFields(header.map("authorization" -> _.asJson))))
      node.run(NodeInput(Json.obj("connection" -> "idp".asJson, "token" -> "${state.request.headers.authorization}".asJson), state))
    }

  "a valid token goes out with who the caller is and their roles" in {
    run(Some(s"Bearer ${token()}")).map { out =>
      out.port shouldBe "out"
      val auth = out.values("auth").hcursor
      auth.get[String]("sub") shouldBe Right("ana")
      auth.get[List[String]]("roles") shouldBe Right(List("admin"))
    }
  }

  "without a token param it reads the Authorization header of the request" in {
    JwtVerifier.Cache.make[IO]().flatMap { cache =>
      val state = Json.obj("request" -> Json.obj("headers" -> Json.obj("authorization" -> s"Bearer ${token()}".asJson)))
      new Pac4jNode[IO](connections, cache).run(NodeInput(Json.obj("connection" -> "idp".asJson), state)).map(_.port shouldBe "out")
    }
  }

  "a request without a token, a token signed with another key, an expired one or from another issuer is denied" in {
    for {
      none <- run(None)
      forged <- run(Some(s"Bearer ${token(secretKey = "another-secret-of-at-least-32-bytes!!")}"))
      expired <- run(Some(s"Bearer ${token(expiresInMs = -120000)}"))
      foreign <- run(Some(s"Bearer ${token(issuer = "https://evil")}"))
    } yield List(none, forged, expired, foreign).map(_.port).distinct shouldBe List("denied")
  }
}
