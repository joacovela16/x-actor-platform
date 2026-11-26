package xplat.flow.http

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.implicits._
import org.http4s.{Method, Request, Response, Status}
import org.scalatest.freespec.AsyncFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.di.{Container, Key}
import xplat.flow.model.HookPath

class HttpEndpointsTest extends AsyncFreeSpec with AsyncIOSpec with Matchers {

  /** A source that serves `template` for `method` and answers `body`. */
  private def source(method: String, template: String, priority: Int, body: String): HttpEndpoints[IO] = {
    val t = HookPath.parse(template).toOption.get
    (m: String, path: List[String]) =>
      IO.pure(t.matches(path).filter(_ => m == method).map(_ => HttpEndpoints.Match[IO](t.specificity, priority, _ => IO.pure(Response[IO](Status.Ok).withEntity(body)))))
  }

  private def call(sources: List[HttpEndpoints[IO]], method: Method, path: String): IO[(Status, String)] =
    HttpEndpoints
      .routes[IO]("hooks", IO.pure(sources))
      .orNotFound
      .run(Request[IO](method, uri"/".withPath(org.http4s.Uri.Path.unsafeFromString(path))))
      .flatMap(r => r.as[String].map(r.status -> _))

  "the most specific endpoint wins, and among those as specific the lowest priority" in {
    val all = List(
      source("GET", "orders/{id}", HttpEndpoints.Priority.Ephemeral, "ephemeral"),
      source("GET", "orders/{id}", HttpEndpoints.Priority.Trigger, "trigger"),
      source("GET", "orders/new", HttpEndpoints.Priority.Plugin, "plugin")
    )
    for {
      byId <- call(all, Method.GET, "/hooks/orders/7")
      lit <- call(all, Method.GET, "/hooks/orders/new")
      none <- call(all, Method.POST, "/hooks/orders/7")
    } yield {
      byId shouldBe (Status.Ok -> "trigger")
      lit shouldBe (Status.Ok -> "plugin")
      none._1 shouldBe Status.NotFound
    }
  }

  "what is installed in the container serves, and stops serving when it is removed" in {
    Container[IO].use { c =>
      val routes = HttpEndpoints.installed(c)
      for {
        reg <- c.provide(Key.declare(HttpEndpoints.Endpoints[IO]).pure[IO](source("GET", "ping", HttpEndpoints.Priority.Plugin, "pong")))
        before <- routes.flatMap(call(_, Method.GET, "/hooks/ping"))
        _ <- reg.remove
        after <- routes.flatMap(call(_, Method.GET, "/hooks/ping"))
      } yield {
        before shouldBe (Status.Ok -> "pong")
        after._1 shouldBe Status.NotFound
      }
    }
  }
}
