package xplat.flow.http

import cats.Monad
import cats.syntax.all._
import xplat.flow.engine.{Deployments, FlowStore}
import xplat.flow.model.{FlowDef, HookPath}
import xplat.flow.nodes.HttpInNode

/** The endpoints of the ephemeral flows: each `core.http-in` node of the latest revision of an ephemeral flow that is enabled. */
object EphemeralEndpoints {

  /** An endpoint: the flow, the node where the run starts, its method and its path. */
  final case class Endpoint(flow: FlowDef, nodeId: String, method: String, path: HookPath, streamsBody: Boolean = false)

  def of(flow: FlowDef): List[Endpoint] =
    flow.nodes.filter(_.kind == HttpInNode.Kind).flatMap { n =>
        HttpInNode.params(n.params).toOption.flatMap(p => HookPath.parse(p.path).toOption.filter(_.segments.nonEmpty).map(Endpoint(flow, n.id, p.httpMethod, _, p.streamsBody)))
      }

  def enabled[F[_]: Monad](store: FlowStore[F], deployments: Deployments[F]): F[List[Endpoint]] =
    deployments.enabled.flatMap(ids => ids.toList.sorted.traverse(store.get(_, None))).map(_.flatten.flatMap(of))

  /** The endpoint that serves `method` and `path`, with the parameters of its path: the most specific (see [[HookPath]]). */
  def route[F[_]: Monad](store: FlowStore[F], deployments: Deployments[F])(method: String, path: String): F[Option[(Endpoint, Map[String, String])]] =
    enabled(store, deployments).map { all =>
      HookPath.best(all.filter(_.method == method.toUpperCase).map(e => e -> e.path), HookPath.split(path))
    }
}
