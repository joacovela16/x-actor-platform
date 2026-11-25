package xplat.flow.http

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import io.circe.Json
import org.http4s._
import org.http4s.circe._
import org.http4s.dsl.io._
import org.http4s.implicits._
import org.scalatest.freespec.AsyncFreeSpec
import org.scalatest.matchers.should.Matchers

class UiAuthTest extends AsyncFreeSpec with AsyncIOSpec with Matchers {

  private val inner = HttpRoutes.of[IO] {
    case req @ GET -> Root / "api" / "flows" => Ok(req.headers.get(org.typelevel.ci.CIString("X-Flow-User")).map(_.head.value).getOrElse("-"))
    case GET -> Root / "hooks" / "x"       => Ok("hook")
    case GET -> Root / "index.html"        => Ok("ui")
  }

  private val config = UiAuth.Config(Map("ana" -> Passwords.hash("correct horse", 20000)), "s" * 32 getBytes "UTF-8")

  private def app = UiAuth[IO](config, inner).map(_.orNotFound)

  private def login(user: String, password: String) =
    Request[IO](Method.POST, uri"/api/auth/login").withEntity(Json.obj("username" -> Json.fromString(user), "password" -> Json.fromString(password)))

  "passwords are hashed with a salt and checked" in IO {
    val h = Passwords.hash("secret-1", 20000)
    Passwords.verify("secret-1", h) shouldBe true
    Passwords.verify("secret-2", h) shouldBe false
    Passwords.hash("secret-1", 20000) should not be h
    Passwords.valid("plain") shouldBe false
  }

  "without a session the API answers 401, the UI and the hooks are open" in app.flatMap { a =>
    for {
      api <- a.run(Request[IO](Method.GET, uri"/api/flows"))
      ui <- a.run(Request[IO](Method.GET, uri"/index.html"))
      hook <- a.run(Request[IO](Method.GET, uri"/hooks/x"))
      me <- a.run(Request[IO](Method.GET, uri"/api/auth/me"))
    } yield {
      api.status shouldBe Status.Unauthorized
      ui.status shouldBe Status.Ok
      hook.status shouldBe Status.Ok
      me.status shouldBe Status.Unauthorized
    }
  }

  "a login gives an HttpOnly cookie that opens the API; a wrong one does not" in app.flatMap { a =>
    for {
      bad <- a.run(login("ana", "nope"))
      ghost <- a.run(login("bob", "correct horse"))
      ok <- a.run(login("ana", "correct horse"))
      c = ok.cookies.find(_.name == UiAuth.Cookie).get
      api <- a.run(Request[IO](Method.GET, uri"/api/flows").addCookie(c.name, c.content))
      who <- api.as[String]
      forged <- a.run(Request[IO](Method.GET, uri"/api/flows").addCookie(c.name, c.content.replace("|", "x|")))
      out <- a.run(Request[IO](Method.POST, uri"/api/auth/logout"))
    } yield {
      bad.status shouldBe Status.Unauthorized
      ghost.status shouldBe Status.Unauthorized
      ok.status shouldBe Status.Ok
      c.httpOnly shouldBe true
      c.sameSite shouldBe Some(SameSite.Lax)
      api.status shouldBe Status.Ok
      who shouldBe "ana"
      forged.status shouldBe Status.Unauthorized
      out.cookies.find(_.name == UiAuth.Cookie).flatMap(_.maxAge) shouldBe Some(0L)
    }
  }

  "a session expires, and is lost when its user is removed" in IO {
    val token = UiAuth.session(config, "ana", 1000L)
    UiAuth.user(config, token, 2000L) shouldBe Some("ana")
    UiAuth.user(config, token, 1000L + config.ttl.toMillis + 1) shouldBe None
    UiAuth.user(config.copy(users = Map.empty), token, 2000L) shouldBe None
  }

  "without users everything is open" in UiAuth[IO](config.copy(users = Map.empty), inner).flatMap(_.orNotFound.run(Request[IO](Method.GET, uri"/api/flows"))).map(_.status shouldBe Status.Ok)
}
