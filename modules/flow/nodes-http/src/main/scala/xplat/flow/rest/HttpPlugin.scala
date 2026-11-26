package xplat.flow.rest

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `http`: `http.request`. Its connections are of the kind `http` of the server. */
final class HttpPlugin extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(HttpNodes.nodes[F](services.connections, Some(services.traces))))
}

object HttpPlugin {
  val Name: String = "http"
}
