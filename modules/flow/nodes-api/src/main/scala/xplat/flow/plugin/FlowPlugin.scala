package xplat.flow.plugin

import xplat.di.{Container, Service}
import cats.effect.kernel.{Async, Resource}
import xplat.flow.entity.EntityDef
import xplat.flow.nodes.{ConnectionKind, NodeType, TriggerSource}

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
  * A plugin gets the server's container of services: what the server and the other plugins publish there, under their keys
  * ([[FlowKeys]]: the connections, the clients, the runner...; `import FlowServices._` reads them as `services.connections`). A
  * factory of a service never asks the container for anything (it holds the container's lock): it declares what it needs with
  * `dependsOn`. Nodes ask for what they use when they run.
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
    * then). Overrides [[nodes]].
    */
  def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    nodes[F](services).map(FlowPlugin.Installed(_))

  /** The nodes, for a plugin that only brings nodes. Prefer [[install]]. */
  def nodes[F[_]: Async](services: Container[F]): Resource[F, List[NodeType[F]]] = Resource.pure(Nil)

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
  val ApiVersion: String = "2.0.0"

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
}
