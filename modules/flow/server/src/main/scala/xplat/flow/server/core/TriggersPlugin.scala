package xplat.flow.server.core

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import xplat.di.Key.declare
import xplat.flow.engine.{CronScheduler, EngineKeys, FlowSchedules}
import xplat.flow.http.{HttpKeys, TriggerRegistry, TriggerSchedules, TriggerSources}
import xplat.flow.plugin.{FlowKeys, FlowPlugin}
import xplat.flow.server.{Examples, ServerKeys}

/** The core plugin `triggers`: the registry of triggers and what starts instances by itself once the server runs, the clock of
  * the schedules and the consumers of the `queue` triggers (the sources that every plugin brings, under
  * [[FlowKeys.TriggerSources]]). It also installs the examples, when the server is asked to.
  */
final class TriggersPlugin extends FlowPlugin {

  override def requires: List[String] = List(PersistencePlugin.Name, ConnectionsPlugin.Name, EnginePlugin.Name)

  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] = {
    val services = context.services.getOrElse(throw new IllegalStateException("the triggers need the server's container"))
    def get[T](k: xplat.di.Key.Single[T]): Resource[F, T] = Resource.eval(services.get(k))
    val start: Resource[F, Unit] =
      for {
        config <- get(ServerKeys.Config)
        engine <- get(EngineKeys.Engine[F])
        triggers <- get(HttpKeys.Triggers[F])
        connections <- get(HttpKeys.ConnectionStore[F])
        deployments <- get(EngineKeys.Deployments[F])
        checkpoints <- get(EngineKeys.Checkpoints[F])
        _ <- Resource.eval(Examples.install[F](engine.store, triggers, connections).whenA(config.examples))
        // Flows that are enabled and have a cron launcher, and the cron triggers, start instances by the clock.
        _ <- CronScheduler.resource[F](engine, (FlowSchedules.enabled(engine.store, deployments), TriggerSchedules.provider(triggers)).mapN(_ ++ _), checkpoints)
        // The consumers of the `queue` triggers start reading.
        _ <- get(HttpKeys.TriggerStates[F])
      } yield ()
    Resource.pure(
      FlowPlugin.Installed[F](
        Nil,
        services = List(
          HttpKeys.Triggers[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => TriggerRegistry.inSlot[F](slot("triggers", false))),
          // Every `queue` trigger reads its queue (a broker's, with `queue`; a collection's changes, with `mongo`) and starts an
          // instance for each message.
          HttpKeys.TriggerStates[F]
            .dependsOn(EngineKeys.Engine[F], HttpKeys.Triggers[F], FlowKeys.Connections[F], FlowKeys.TriggerSources[F], EngineKeys.Tracing[F])
            .resource[F]((engine, triggers, connections, sources, tracing) =>
              Resource.eval(sources.current).flatMap(s => TriggerSources.resource[F](engine, triggers, connections, s, tracing = tracing))
            )
        ),
        start = Some(start)
      )
    )
  }
}

object TriggersPlugin {
  val Name: String = "triggers"
}
