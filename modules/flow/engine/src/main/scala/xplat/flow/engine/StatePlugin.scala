package xplat.flow.engine

import xplat.di.Container

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import xplat.di.{Key, Service}
import xplat.flow.nodes.{KvStore, Locks, StateDescriptors, StateNode}
import xplat.flow.plugin.FlowPlugin

/** The built-in plugins of shared state, one per prefix of their kinds: `vars` (variables of the run), `kv` (keys shared by every
  * run, published as [[KvStore.Service]]) and `lock` (locks between instances, published as [[Locks.Service]]). The store and the
  * locks are in memory, in this process.
  */
final class StatePlugin(val name: String) extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.eval((KvStore.memory[F], Locks.memory[F]).tupled).map { case (kv, locks) =>
      val nodes = StateDescriptors.all.filter(_.kind.startsWith(s"$name.")).map(new StateNode[F](_, kv, locks))
      val services: List[Service[F]] = name match {
        case StatePlugin.Kv   => List(Key.declare(KvStore.Service[F]).pure[F](kv))
        case StatePlugin.Lock => List(Key.declare(Locks.Service[F]).pure[F](locks))
        case _                => Nil
      }
      FlowPlugin.Installed(nodes, services = services)
    }
}

object StatePlugin {
  val Vars: String = "vars"
  val Kv: String = "kv"
  val Lock: String = "lock"
  val Names: List[String] = List(Vars, Kv, Lock)
}
