package xplat.flow.notify

import cats.effect.kernel.{Async, Resource}
import xplat.flow.nodes.ConnectionKind
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `notify`: email (SMTP), Slack and webhooks. */
final class NotifyPlugin extends FlowPlugin {
  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(List(new EmailNode[F](context.connections), new SlackNode[F](context.connections), new WebhookNode[F](context.connections))))

  override def connectionKinds: List[ConnectionKind] = NotifyKinds.all
}

object NotifyPlugin {
  val Name: String = "notify"
}
