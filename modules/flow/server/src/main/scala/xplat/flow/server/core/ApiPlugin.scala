package xplat.flow.server.core

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.Console
import cats.syntax.all._
import xplat.di.Key.declare
import xplat.flow.engine.EngineKeys
import xplat.flow.http.{AdminRoutes, Bundle, BundleRoutes, EntityRoutes, FlowHttp, FlowRoutes, HookRoutes, HttpEndpoints, HttpKeys, MetricsRoutes, ServerRoutes, UiAuth}
import xplat.flow.plugin.{FlowKeys, FlowPlugin}
import xplat.flow.server.ServerKeys

/** The core plugin `api` (FlowHttp): the API, the hooks and the UI, behind the login.
  *
  *  - What serves the hooks is under [[HttpEndpoints.Endpoints]]: it installs the triggers and the `core.http-in` nodes of the
  *    ephemeral flows; any plugin can install more.
  *  - What the server answers is under [[HttpEndpoints.Routes]]: it installs each group of the API (flows, admin, entities,
  *    bundles, metrics, the server's settings, the hooks) as a service of its own; any plugin can install more (the dead letters
  *    of `stream`).
  *  - [[HttpKeys.App]] is all of it, with the UI after it and the login in front: what the HTTP server serves.
  */
final class ApiPlugin extends FlowPlugin {

  override def requires: List[String] = List(PersistencePlugin.Name, ConnectionsPlugin.Name, EnginePlugin.Name, TriggersPlugin.Name)

  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] = {
    implicit val console: Console[F] = Console.make[F]
    val services = context.services.getOrElse(throw new IllegalStateException("the API needs the server's container"))
    Resource.pure(
      FlowPlugin.Installed[F](
        Nil,
        services = List(
          HttpEndpoints.Endpoints[F]
            .dependsOn(EngineKeys.Engine[F], HttpKeys.Triggers[F], HttpKeys.Secrets[F], EngineKeys.Tracing[F], EngineKeys.Deployments[F])
            .pure[F]((engine, triggers, secrets, tracing, deployments) => HttpEndpoints.all[F](HookRoutes.endpoints[F](engine, triggers, secrets, tracing, Some(deployments)))),
          // Each group of routes is a service of its own, with what it needs as its dependencies (a factory never asks the
          // container for anything: it holds the container's lock).
          HttpEndpoints.Routes[F].dependsOn(EngineKeys.Engine[F], EngineKeys.Deployments[F], HttpKeys.Drafts[F]).pure[F](FlowRoutes[F](_, _, _)),
          // The statuses of the plugins are installed by the server once every plugin is loaded, before the routes are first used.
          HttpEndpoints.Routes[F]
            .dependsOn(EngineKeys.Engine[F], HttpKeys.Triggers[F], HttpKeys.ConnectionStore[F], FlowKeys.Clients[F], HttpKeys.Plugins)
            .pure[F]((engine, triggers, connections, clients, plugins) => AdminRoutes[F](engine, triggers, connections, Some(clients), plugins)),
          HttpEndpoints.Routes[F].dependsOn(EngineKeys.Engine[F], HttpKeys.EntityStore[F]).pure[F](EntityRoutes[F](_, _)),
          HttpEndpoints.Routes[F]
            .dependsOn(EngineKeys.Engine[F], HttpKeys.Triggers[F], HttpKeys.ConnectionStore[F], EngineKeys.Deployments[F], HttpKeys.Drafts[F], HttpKeys.EntityStore[F])
            .pure[F]((engine, triggers, connections, deployments, drafts, entities) =>
              BundleRoutes[F](new Bundle.Service[F](engine, triggers, connections, deployments, drafts, Some(entities)))
            ),
          HttpEndpoints.Routes[F]
            .dependsOn(EngineKeys.FlowMetrics[F], HttpKeys.TriggerStates[F], FlowKeys.Clients[F])
            .pure[F]((metrics, states, clients) => MetricsRoutes[F](MetricsRoutes.Sources(metrics, states, Some(clients)))),
          HttpEndpoints.Routes[F].dependsOn(ServerKeys.Config).pure[F](c => ServerRoutes[F](c.hooksPrefix)),
          // The hooks: whatever is installed under HttpEndpoints.Endpoints, asked on each request.
          HttpEndpoints.Routes[F].dependsOn(ServerKeys.Config).pure[F](c => HttpEndpoints.routes[F](c.hooksPrefix, HttpEndpoints.installed(services))),
          HttpKeys.App[F].dependsOn(ServerKeys.Config).eval[F] { config =>
            Async[F]
              .delay(config.sessionSecret.fold { val b = new Array[Byte](32); new java.security.SecureRandom().nextBytes(b); b }(_.getBytes("UTF-8")))
              .flatMap(secret => UiAuth[F](UiAuth.Config(config.users, secret, secure = config.secureCookie), FlowHttp.installed[F](services)))
          }
        )
      )
    )
  }
}

object ApiPlugin {
  val Name: String = "api"

}
