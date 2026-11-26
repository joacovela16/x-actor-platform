package xplat.flow.mongo

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import xplat.flow.mongo.api.MongoPool
import xplat.flow.nodes.ConnectionKind
import cats.effect.{Async, Resource}
import xplat.flow.model.NodeCatalog
import xplat.flow.nodes.{Connections, NodeType}
import xplat.flow.plugin.FlowPlugin
import xplat.flow.stream.{StreamNodeType, StreamPlugin}

/** The nodes that use MongoDB, to give to the engine as `extraNodes`:
  *
  * {{{
  * MongoNodes.resource[F](connections).use(nodes => ActorFlowEngine.make[F](system, journal, extraNodes = nodes))
  * }}}
  *
  * The clients they open live as long as the resource, and are closed with it.
  */
object MongoNodes {

  /** The kinds of connection that these nodes need, to pass to the `ConnectionStore`. */
  val connectionKinds: List[ConnectionKind] = MongoKinds.all

  val catalog: NodeCatalog = new NodeCatalog(List(FindNode.descriptor, AggregateNode.descriptor, InsertNode.descriptor, UpdateNode.descriptor, DeleteNode.descriptor))

  def nodes[F[_]](connections: Connections[F], pool: MongoPool[F])(implicit A: Async[F]): List[NodeType[F]] =
    List(new FindNode[F](connections, pool), new AggregateNode[F](connections, pool), new InsertNode[F](connections, pool), new UpdateNode[F](connections, pool), new DeleteNode[F](connections, pool))

  /** The stream source of these nodes (MongoSource), for the plugin `stream`: it uses the pool of the plugin `mongo`
    * (or the clients of the server, without a global container). */
  val streamExtra: StreamPlugin.Extra = new StreamPlugin.Extra {
    def apply[F[_]: Async](services: Container[F]): List[StreamNodeType[F]] = {
      val pool = Some(services).fold(MongoPools.on[F](services.clients))(MongoPools.published[F](_))
      List(new MongoSource[F](services.connections, pool))
    }
  }

  def resource[F[_]](connections: Connections[F])(implicit A: Async[F]): Resource[F, List[NodeType[F]]] =
    MongoPools.make[F].map(pool => nodes[F](connections, pool))
}
