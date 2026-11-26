package xplat.flow.notify

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.nodes.ConnectionKind
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `notify`: email (SMTP), Slack and webhooks. */
final class NotifyPlugin extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(List(new EmailNode[F](services.connections), new SlackNode[F](services.connections), new WebhookNode[F](services.connections))))

  override def connectionKinds: List[ConnectionKind] = NotifyKinds.all
}

object NotifyPlugin {
  val Name: String = "notify"
}
