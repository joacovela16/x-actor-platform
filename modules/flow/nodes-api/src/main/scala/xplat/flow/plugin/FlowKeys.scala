package xplat.flow.plugin

import xplat.di.{Key, Service}
import xplat.flow.engine.SegmentMetrics
import xplat.flow.entity.{EntityCatalog, EntityDef}
import xplat.flow.nodes.{ClientPool, ConnectionKind, Connections, FlowRunner, NodeType, StateStore, Traces, TriggerSource}

/** The keys of the services that every plugin can use, in the server's container. The core plugins of the server publish the
  * single ones; the multiple ones gather what every plugin brings (the loader publishes there what a plugin installs).
  *
  * Keys of services of the server that plugins do not see (the engine, the stores of the API) are in the modules that have their
  * types (`EngineKeys`, `HttpKeys`, `ServerKeys`).
  */
object FlowKeys {

  /** The named connections, with their secrets resolved. */
  def Connections[F[_]]: Key.Single[Connections[F]] = Key.single[Connections[F]]("flow.connections")

  /** The pool of clients of the server (see [[ClientPool]]). */
  def Clients[F[_]]: Key.Single[ClientPool[F]] = Key.single[ClientPool[F]]("flow.clients")

  /** Starts flows: the engine's runner. */
  def Runner[F[_]]: Key.Single[FlowRunner[F]] = Key.single[FlowRunner[F]]("flow.runner")

  /** Where the nodes of streams say how they go. */
  def Metrics[F[_]]: Key.Single[SegmentMetrics[F]] = Key.single[SegmentMetrics[F]]("flow.segment-metrics")

  /** The entities of the business model, as they are each time they are asked for. */
  def Entities[F[_]]: Key.Single[F[EntityCatalog]] = Key.single[F[EntityCatalog]]("flow.entities")

  /** The `traceparent` of a running node. */
  def Traces[F[_]]: Key.Single[Traces[F]] = Key.single[Traces[F]]("flow.traces")

  /** What nodes keep across restarts. */
  def State[F[_]]: Key.Single[StateStore[F]] = Key.single[StateStore[F]]("flow.node-state")

  /** The kinds of node of every plugin, with their final names. */
  def Nodes[F[_]]: Key.Multiple[NodeType[F]] = Key.multiple[NodeType[F]]("flow.nodes")

  /** The kinds of connection of every plugin. */
  val ConnectionKinds: Key.Multiple[ConnectionKind] = Key.multiple[ConnectionKind]("flow.connection-kinds")

  /** The sources that start flows for triggers. */
  def TriggerSources[F[_]]: Key.Multiple[TriggerSource[F]] = Key.multiple[TriggerSource[F]]("flow.trigger-sources")

  /** What goes in the container of each run of a flow. */
  def PerRun[F[_]]: Key.Multiple[Service[F]] = Key.multiple[Service[F]]("flow.per-run")

  /** The entities the plugins bring, each with the id of its plugin. */
  val PluginEntities: Key.Multiple[(String, EntityDef)] = Key.multiple[(String, EntityDef)]("flow.plugin-entities")
}
