package xplat.flow.http

import cats.effect.Async
import cats.effect.std.Console
import cats.syntax.all._
import org.http4s.HttpRoutes

/** What the HTTP server of the flow module answers: whatever the plugins installed in the container under
  * [[HttpEndpoints.Routes]] (the `api` core plugin installs each group of the API and the hooks), and the UI after it.
  */
object FlowHttp {

  /** Everything installed in `services` under [[HttpEndpoints.Routes]], in the order it was installed and as it is on each
    * request, and the UI after it.
    */
  def installed[F[_]: Async: Console](services: xplat.di.Container[F], staticRoot: String = "/public"): HttpRoutes[F] = {
    val live: HttpRoutes[F] = cats.data.Kleisli { (req: org.http4s.Request[F]) =>
      cats.data.OptionT(services.get(HttpEndpoints.Routes[F]).flatMap(_.current).flatMap(rs => rs.foldLeft(HttpRoutes.empty[F])(_ <+> _).run(req).value))
    }
    ErrorHandler(live <+> StaticRoutes(staticRoot))
  }
}
