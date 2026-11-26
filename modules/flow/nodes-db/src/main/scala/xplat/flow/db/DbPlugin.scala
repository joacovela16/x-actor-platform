package xplat.flow.db

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.nodes.ConnectionKind
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `db`: the nodes of relational databases and their kinds of connection. Its pool of JDBC connections is a
  * service of its own, on the clients of the server.
  */
final class DbPlugin extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(DbNodes.nodes[F](services.connections, DbPool.on[F](services.clients))))

  override def connectionKinds: List[ConnectionKind] = DbNodes.connectionKinds
}

object DbPlugin {
  val Name: String = "db"
}
