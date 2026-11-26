package xplat.flow.server.core

import xplat.di.Container

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import xplat.di.Key.declare
import xplat.flow.http.{ConnectionStore, HttpKeys, SecretStore}
import xplat.flow.nodes.{ClientPool, ConnectionKind}
import xplat.flow.plugin.{FlowKeys, FlowPlugin}
import xplat.flow.server.ServerKeys

/** The core plugin `connections`: the secrets, the named connections (of the kinds that every plugin brings, under
  * [[FlowKeys.ConnectionKinds]]), the pool of clients that they open and the view of them that the nodes use.
  */
final class ConnectionsPlugin extends FlowPlugin {

  override def requires: List[String] = List(PersistencePlugin.Name)

  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(
      FlowPlugin.Installed[F](
        Nil,
        services = List(
          HttpKeys.Secrets[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => SecretStore.inSlot[F](slot("secrets", true))),
          // The clients of connections (MongoDB, JDBC pools, publishers) are opened once and lent to the nodes.
          FlowKeys.Clients[F].dependsOn(ServerKeys.Config).resource[F](c => ClientPool.make[F](c.pool)),
          // When a connection is edited or deleted, its clients are closed as soon as they are returned.
          HttpKeys.ConnectionStore[F]
            .dependsOn(FlowKeys.ConnectionKinds, HttpKeys.Secrets[F], HttpKeys.Slots[F], FlowKeys.Clients[F])
            .eval[F] { (kinds, secrets, slot, clients) =>
              kinds.current.flatMap(ks => ConnectionStore.inSlot[F](ConnectionKind.defaults ++ ks, secrets, slot("connections", false), onChange = Some(clients.retire)))
            },
          // The nodes find their connections by name, with their secrets.
          FlowKeys.Connections[F].dependsOn(HttpKeys.ConnectionStore[F], HttpKeys.Secrets[F]).pure[F]((store, secrets) => ConnectionStore.provider[F](store, secrets))
        )
      )
    )
}

object ConnectionsPlugin {
  val Name: String = "connections"
}
