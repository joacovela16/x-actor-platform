package xplat.flow.http

import xplat.flow.model.HookPath

import cats.effect.Async
import io.circe.Json
import org.http4s.HttpRoutes
import org.http4s.circe.CirceEntityEncoder._
import org.http4s.dsl.Http4sDsl

/** `GET /api/server`: how this server is set up, for the UI. For now, where the hooks of the triggers are served. */
object ServerRoutes {

  def apply[F[_]: Async](hooksPrefix: String): HttpRoutes[F] = {
    val dsl = Http4sDsl[F]
    import dsl._
    HttpRoutes.of[F] { case GET -> Root / "api" / "server" =>
      Ok(Json.obj("hooksPrefix" -> Json.fromString(HookPath.split(hooksPrefix).mkString("/"))))
    }
  }
}
