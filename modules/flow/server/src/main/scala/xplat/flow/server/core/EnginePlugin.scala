package xplat.flow.server.core

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.Console
import cats.syntax.all._
import xplat.di.Key.declare
import xplat.flow.engine.{ActorFlowEngine, EngineKeys, FlowMetrics, FlowObserver, FlowStore, FlowTracing, SegmentMetrics}
import xplat.flow.http.{EntityStore, FlowDrafts, HttpKeys, JsonCheckpoints, JsonDeployments, JsonFlowStore}
import xplat.flow.model.Types
import xplat.flow.nodes.Traces
import xplat.flow.plugin.{FlowKeys, FlowPlugin}
import xplat.flow.server.{OtlpTraces, ServerKeys}

/** The core plugin `engine`: the entities of the business model, the definitions of the flows, which are enabled, their drafts,
  * the metrics and traces of the instances, and the engine that runs them, with the kinds of node of every plugin (under
  * [[FlowKeys.Nodes]]). The engine is built the first time it is asked for, once every plugin is installed.
  */
final class EnginePlugin extends FlowPlugin {

  override def requires: List[String] = List(PersistencePlugin.Name)

  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] = {
    implicit val console: Console[F] = Console.make[F]
    val services = context.services.getOrElse(throw new IllegalStateException("the engine needs the server's container"))
    Resource.pure(
      FlowPlugin.Installed[F](
        Nil,
        services = List(
          // The nodes of streams report how they go to this, and the engine shows it in the status of the instances.
          FlowKeys.Metrics[F].eval[F](SegmentMetrics.inMemory[F].widen[SegmentMetrics[F]]),
          // Traces, when there is a collector to send them to: made from the audit of the instances, sent by OTLP.
          EngineKeys.Tracing[F].dependsOn(ServerKeys.Config).resource[F] { c =>
            c.otel.traverse(o => OtlpTraces.resource[F](o).evalMap(FlowTracing.make[F](_)) <* Resource.eval(console.println(s"traces go to ${o.endpoint} as '${o.service}'")))
          },
          FlowKeys.Traces[F].dependsOn(EngineKeys.Tracing[F]).pure[F](t => t.fold(Traces.none[F])(x => x: Traces[F])),
          // What the instances do, measured from their audit: `/metrics` and the health view.
          EngineKeys.FlowMetrics[F].eval[F](FlowMetrics.make[F]()),
          // The entities of the business model: those edited in the UI, those of code and those of the plugins.
          HttpKeys.EntityStore[F].dependsOn(HttpKeys.Slots[F], ServerKeys.CodeEntities, FlowKeys.PluginEntities).eval[F] { (slot, code, plugins) =>
            for {
              fromPlugins <- plugins.current
              store <- EntityStore.inSlot[F](
                slot("entities", false),
                code.map(EntityStore.Fixed(_, EntityStore.Source.Code)) ++
                  fromPlugins.map { case (plugin, e) => EntityStore.Fixed(e, EntityStore.Source.plugin(plugin)) }
              )
              _ <- store.shadowed.flatMap(_.traverse_(n => console.println(s"entity $n: the one defined in code is used, not the one edited")))
            } yield store
          },
          FlowKeys.Entities[F].dependsOn(HttpKeys.EntityStore[F]).pure[F](_.catalog),
          EngineKeys.Deployments[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => JsonDeployments.inSlot[F](slot("deployments", false))),
          EngineKeys.Checkpoints[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => JsonCheckpoints.inSlot[F](slot("checkpoints", false))),
          HttpKeys.Drafts[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => FlowDrafts.inSlot[F](slot("drafts", false))),
          EnginePlugin.Setup[F].dependsOn(ServerKeys.Config, FlowKeys.PerRun[F], HttpKeys.Slots[F]).pure[F]((c, r, s) => EnginePlugin.SetupOf(c, r, s)),
          // A factory never asks the container for anything (it holds the container's lock): what it needs are its dependencies.
          EngineKeys.Engine[F]
            .dependsOn(EngineKeys.System[F], EngineKeys.Journal[F], FlowKeys.Nodes[F], FlowKeys.Metrics[F], HttpKeys.EntityStore[F], EngineKeys.Tracing[F], EngineKeys.FlowMetrics[F], EnginePlugin.Setup[F])
            .eval[F] { (system, journal, nodes, metrics, entities, tracing, flowMetrics, setup) =>
              val types: F[Types] = entities.catalog.widen[Types]
              val config = setup.config
              val slot = setup.slots
              for {
                perRun <- setup.perRun.current
                all <- nodes.current
                engine <- ActorFlowEngine.make[F](
                  system,
                  journal,
                  extraNodes = all,
                  config = ActorFlowEngine.Config(nodeTimeout = config.nodeTimeout),
                  store = Some(catalog => JsonFlowStore.inSlot[F](catalog, slot("flows", false), types).map(s => s: FlowStore[F])),
                  metrics = Some(metrics),
                  types = Some(types),
                  coreNodes = false,
                  observer = Some(FlowObserver.all[F](flowMetrics :: tracing.toList)),
                  services = Some(services),
                  runServices = perRun
                )
              } yield engine
            },
          FlowKeys.Runner[F].dependsOn(EngineKeys.Engine[F]).pure[F](_.runner)
        )
      )
    )
  }
}

object EnginePlugin {
  val Name: String = "engine"

  /** What else the engine is built with: more than a factory can take as dependencies. */
  final case class SetupOf[F[_]](config: xplat.flow.server.ServerConfig, perRun: xplat.di.Many[F, xplat.di.Service[F]], slots: HttpKeys.Slots[F])

  private def Setup[F[_]]: xplat.di.Key.Single[SetupOf[F]] = xplat.di.Key.single[SetupOf[F]]("flow.engine.setup")
}
