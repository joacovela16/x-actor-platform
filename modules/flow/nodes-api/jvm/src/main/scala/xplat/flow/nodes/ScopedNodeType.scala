package xplat.flow.nodes

import xplat.di.Container
import xplat.flow.model.{NodeInput, NodeOutput}

/** A node that uses the container of its run (see [[RunScope]]): the engine calls [[run(input, scope)]] instead of `run(input)`.
  * `run(input)` is what it does where there is no run (a tool, a test that does not give one).
  */
trait ScopedNodeType[F[_]] extends NodeType[F] {
  def run(input: NodeInput, scope: Container[F]): F[NodeOutput]
}

object ScopedNodeType {

  /** Runs `node` with the scope when it wants one and there is one. */
  def run[F[_]](node: NodeType[F], input: NodeInput, scope: Option[Container[F]]): F[NodeOutput] =
    (node, scope) match {
      case (s: ScopedNodeType[F] @unchecked, Some(c)) => s.run(input, c)
      case _                                           => node.run(input)
    }
}
