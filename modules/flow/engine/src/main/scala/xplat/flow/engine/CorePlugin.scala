package xplat.flow.engine

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.nodes.CoreNodes
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `core`: `core.if`, `core.subflow`, `core.respond` and `core.cron`. The subflow node starts flows through the
  * runner of the context; the cron node counts time with [[CronSchedule]].
  */
final class CorePlugin extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed((CoreNodes.registry[F](services.runner, CronSchedule.nextFire).types :+ new xplat.flow.nodes.ForEachRunner[F](services.runner))))
}

object CorePlugin {
  val Name: String = "core"
}
