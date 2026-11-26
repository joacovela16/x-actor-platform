package xplat.flow.engine

import xplat.core.api.ActorSystem
import xplat.core.persistence.api.Journal
import xplat.di.Key

/** The keys of the services of the engine in the server's container: the `engine` core plugin of the server publishes them. */
object EngineKeys {

  def System[F[_]]: Key.Single[ActorSystem[F]] = Key.single[ActorSystem[F]]("flow.actor-system")

  def Journal[F[_]]: Key.Single[Journal[F]] = Key.single[Journal[F]]("flow.journal")

  def Engine[F[_]]: Key.Single[FlowEngine[F]] = Key.single[FlowEngine[F]]("flow.engine")

  /** Which flows are enabled. */
  def Deployments[F[_]]: Key.Single[Deployments[F]] = Key.single[Deployments[F]]("flow.deployments")

  /** Where the clocks of the schedules keep their last tick. */
  def Checkpoints[F[_]]: Key.Single[Checkpoints[F]] = Key.single[Checkpoints[F]]("flow.checkpoints")

  /** The traces of the instances, when there is a collector to send them to. */
  def Tracing[F[_]]: Key.Single[Option[FlowTracing[F]]] = Key.single[Option[FlowTracing[F]]]("flow.tracing")

  /** What the instances do, measured from their audit. */
  def FlowMetrics[F[_]]: Key.Single[FlowMetrics[F]] = Key.single[FlowMetrics[F]]("flow.flow-metrics")
}
