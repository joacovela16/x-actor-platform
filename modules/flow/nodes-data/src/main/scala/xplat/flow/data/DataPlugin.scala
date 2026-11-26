package xplat.flow.data

import xplat.di.Container

import cats.effect.kernel.{Async, Resource}
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `data`: validating against a JSON Schema, and JSON / CSV / XML / YAML (crypto is [[CryptoPlugin]]). Its stream operators (CSV) go with the plugin `stream`: see [[DataNodes.streamExtra]].
  */
final class DataPlugin extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(DataNodes.nodes[F]))
}

object DataPlugin {
  val Name: String = "data"
}
