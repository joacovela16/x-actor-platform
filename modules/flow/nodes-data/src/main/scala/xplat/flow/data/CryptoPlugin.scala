package xplat.flow.data

import cats.effect.kernel.{Async, Resource}
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `crypto`: hash, HMAC, UUID and AES-GCM. The keys are connections of kind `secret`. */
final class CryptoPlugin extends FlowPlugin {
  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(DataNodes.crypto[F](context.connections)))
}

object CryptoPlugin {
  val Name: String = "crypto"
}
