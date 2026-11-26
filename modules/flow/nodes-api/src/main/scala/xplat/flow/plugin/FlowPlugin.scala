package xplat.flow.plugin

import xplat.di.{Container, Service}
import cats.Applicative
import cats.effect.kernel.{Async, Resource}
import xplat.flow.engine.SegmentMetrics
import xplat.flow.entity.{EntityCatalog, EntityDef}
import xplat.flow.nodes.{ClientPool, ConnectionKind, Connections, FlowRunner, NodeType, StateStore, Traces, TriggerSource}

/** What a plugin brings to the server: kinds of node, kinds of connection and entities of the business model. Every node of the
  * server comes from a plugin: the built-in ones (`core`, `db`, `stream`...) implement this same trait.
  *
  * An external plugin is a jar with a `flow-plugin.json` manifest (see [[PluginManifest]]) and a `ServiceLoader` entry
  * `META-INF/services/xplat.flow.plugin.FlowPlugin` naming its implementation, which needs a constructor without
  * arguments. It is compiled against `flow-nodes-api` as `Provided`: the server brings the API, cats-effect and circe.
  *
  * Kinds of node of an external plugin are named without prefix (`lookup`); the server registers them as
  * `<plugin>.<kind>@<major>` (`ipa.lookup@1`), so plugins never collide and two majors of one plugin can be installed side by
  * side. Built-in plugins name their kinds in full (`db.query`). Kinds of connection keep their name, which must be the
  * plugin's name or start with it (`ipa`, `ipa.oauth`).
  *
  * Services of the plugin (pools, clients, caches, logic its nodes share) are built in [[install]]. Those it publishes go to one
  * of two levels of the server's container of services (`xplat.di`):
  *   - [[FlowPlugin.Installed.services]]: the global container, once for the whole server; released when it stops.
  *   - [[FlowPlugin.Installed.perRun]]: the container of each run of a flow, a scope of the global one that lives while the run
  *     does (see `RunScope`); they may depend on global services and on what the run has (`RunScope.Run`...).
  *
  * A plugin that uses a service of another knows its key by depending, in its build, on the module where the other publishes it
  * (an API module, such as `flow-nodes-mongo-api`), and says so in [[requires]] (or `requires` in its manifest): it is installed
  * after the other, and is not loaded if the other is not.
  */
trait FlowPlugin {

  /** What the plugin installs, built once when the server starts and released when it stops (a client opened here is closed
    * then). Overrides [[nodes]]; a plugin written for API 1.0 implements `nodes` only.
    */
  def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
    nodes[F](context).map(FlowPlugin.Installed(_))

  /** The nodes, for a plugin that only brings nodes. Prefer [[install]]. */
  def nodes[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, List[NodeType[F]]] = Resource.pure(Nil)

  def connectionKinds: List[ConnectionKind] = Nil

  /** The plugins, by name, whose services this one uses: they are installed first, and without them this one is not loaded. */
  def requires: List[String] = Nil

  /** For a plugin of the server: the packages (prefixes) where it publishes the keys and types of its services, which the jar
    * plugins that require it load from the server even if they bring a copy. A jar plugin says it in its manifest.
    */
  def exports: List[String] = Nil

  /** Entities of the business model, written with the DSL of `xplat.flow.entity.dsl`. They keep their names (no prefix) and cannot
    * be edited in the server; two plugins that bring an entity with the same name cannot both be loaded.
    */
  def entities: List[EntityDef] = Nil

}

object FlowPlugin {

  /** The version of this API. A server loads the plugins built for its major version. */
  val ApiVersion: String = "1.4.0"

  /** What a plugin installed.
    *
    * @param triggers
    *   sources that start flows for triggers.
    * @param services
    *   what it publishes in the global container of services, for its nodes and for the plugins that require it.
    * @param perRun
    *   what it publishes in the container of each run of a flow, made again for each run.
    * @param start
    *   what it runs once every plugin is installed, for as long as the server runs (a clock, a consumer); in the order of the
    *   plugins. Its services are built when asked for, so what it gets here sees what every plugin published.
    */
  final case class Installed[F[_]](
      nodes: List[NodeType[F]],
      triggers: List[TriggerSource[F]] = Nil,
      services: List[Service[F]] = Nil,
      perRun: List[Service[F]] = Nil,
      start: Option[Resource[F, Unit]] = None
  )

  /** What the server lends to the nodes of a plugin.
    *
    * @param connections
    *   the named connections, with their secrets resolved.
    * @param clients
    *   the pool of clients of the server, for clients that are expensive to open (see [[ClientPool]]).
    * @param runner
    *   starts other flows (and waits for them, if asked). It works once the engine is up: nodes only use it when they run.
    * @param metrics
    *   where nodes that run for long (stream segments) say how they go; the status of the instances shows it.
    * @param entities
    *   the entities of the business model as they are each time they are asked for.
    * @param traces
    *   the `traceparent` of a running node, for the nodes that call other systems to send it on.
    * @param state
    *   where nodes keep what has to outlive a restart (the checkpoints of stream segments).
    * @param services
    *   the global container of services: what the server and the plugins installed before this one (those it requires) publish.
    *   None in tools and tests that have none.
    */
  final case class Context[F[_]](
      connections: Connections[F],
      clients: ClientPool[F],
      runner: FlowRunner[F],
      metrics: SegmentMetrics[F],
      entities: F[EntityCatalog],
      traces: Traces[F],
      state: StateStore[F],
      services: Option[Container[F]] = None
  )

  object Context {

    /** The context that the services of `services` make: each part is looked up when it is used (under [[FlowKeys]]), so a
      * plugin installed before the one that publishes it gets it too, as long as it only uses it once the server runs.
      */
    def of[F[_]](services: Container[F])(implicit F: cats.effect.kernel.Sync[F]): Context[F] = {
      import cats.syntax.flatMap._
      def get[T](k: xplat.di.Key.Single[T]): F[T] = services.get(k)
      Context(
        connections = (name: String) => get(FlowKeys.Connections[F]).flatMap(_.resolve(name)),
        clients = new ClientPool[F] {
          def use[C, A](kind: ClientPool.Kind[F, C], connection: Connections.Resolved, extra: String)(f: C => F[A]): F[A] =
            get(FlowKeys.Clients[F]).flatMap(_.use(kind, connection, extra)(f))
          def retire(connection: String): F[Unit] = get(FlowKeys.Clients[F]).flatMap(_.retire(connection))
          override def close(connection: String): F[Unit] = get(FlowKeys.Clients[F]).flatMap(_.close(connection))
          def clients: F[List[ClientPool.Client]] = get(FlowKeys.Clients[F]).flatMap(_.clients)
        },
        runner = FlowRunner.later(get(FlowKeys.Runner[F])),
        metrics = new SegmentMetrics[F] {
          def report(instanceId: String, nodeId: String, snapshot: io.circe.Json): F[Unit] = get(FlowKeys.Metrics[F]).flatMap(_.report(instanceId, nodeId, snapshot))
          def snapshot(instanceId: String): F[Map[String, io.circe.Json]] = get(FlowKeys.Metrics[F]).flatMap(_.snapshot(instanceId))
          def clear(instanceId: String, nodeId: String): F[Unit] = get(FlowKeys.Metrics[F]).flatMap(_.clear(instanceId, nodeId))
        },
        entities = get(FlowKeys.Entities[F]).flatten,
        traces = (instanceId: String, nodeId: String) => get(FlowKeys.Traces[F]).flatMap(_.traceparent(instanceId, nodeId)),
        state = new StateStore[F] {
          def get(key: String): F[Option[io.circe.Json]] = services.get(FlowKeys.State[F]).flatMap(_.get(key))
          def put(key: String, value: io.circe.Json): F[Unit] = services.get(FlowKeys.State[F]).flatMap(_.put(key, value))
          def delete(key: String): F[Unit] = services.get(FlowKeys.State[F]).flatMap(_.delete(key))
        },
        services = Some(services)
      )
    }

    /** A context with only connections and clients: no flows to run, metrics that go nowhere, no entities. For tests and tools. */
    def basic[F[_]: Applicative](connections: Connections[F], clients: ClientPool[F]): Context[F] =
      Context(connections, clients, FlowRunner.none[F], SegmentMetrics.none[F], Applicative[F].pure(EntityCatalog.empty), Traces.none[F], StateStore.none[F])
  }
}
