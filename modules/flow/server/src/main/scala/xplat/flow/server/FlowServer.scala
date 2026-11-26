package xplat.flow.server

import xplat.di.{Container, Key}
import xplat.flow.nodes.ConnectionKind
import cats.effect.{Async, Resource}
import cats.effect.std.Console
import cats.syntax.all._
import com.comcast.ip4s.{Host, Port}
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import xplat.flow.engine.CorePlugin
import xplat.flow.entity.EntityDef
import xplat.flow.ai.{AiPlugin, Cassettes}
import xplat.flow.db.{DbNodes, DbPlugin}
import xplat.flow.mongo.{MongoNodes, MongoPlugin}
import xplat.flow.nodes.EntityPlugin
import xplat.flow.http.HttpKeys
import xplat.flow.rest.HttpPlugin
import xplat.flow.queue.QueuePlugin
import xplat.flow.plugin.{FlowPlugin, PluginLoader, PluginStatus}
import xplat.flow.script.{ScriptNodes, ScriptPlugin}
import xplat.flow.stream.StreamPlugin

import scala.concurrent.duration._

/** The whole flow application, over any `F`: a container of services and the plugins that fill it. The core plugins
  * (`persistence`, `connections`, `engine`, `triggers`, `api`) bring the journal, the stores, the engine, the clock and the consumers of
  * the triggers, and the HTTP API; the extensions, the kinds of node; the plugins of a directory, more of them. Then it serves
  * [[HttpKeys.App]]. The effect type is chosen by whoever starts it (see [[AppIO]]).
  */
object FlowServer {

  /** The plugins that come with the server: every kind of node it has. */
  private[server] def builtins(config: ServerConfig): List[PluginLoader.Builtin] = {
    val cassettes = config.aiCassettes match {
      case ServerConfig.AiCassettes.Off         => Cassettes.Mode.Off
      case ServerConfig.AiCassettes.Record(dir) => Cassettes.Mode.Record(dir)
      case ServerConfig.AiCassettes.Replay(dir) => Cassettes.Mode.Replay(dir)
    }
    List(
      PluginLoader.Builtin(CorePlugin.Name, new CorePlugin)
    ) ++ xplat.flow.engine.StatePlugin.Names.map(n => PluginLoader.Builtin(n, new xplat.flow.engine.StatePlugin(n))) ++ List(
      PluginLoader.Builtin(EntityPlugin.Name, new EntityPlugin),
      PluginLoader.Builtin(ScriptPlugin.Name, new ScriptPlugin(scala = config.scalaNodes)),
      PluginLoader.Builtin(DbPlugin.Name, new DbPlugin),
      PluginLoader.Builtin(MongoPlugin.Name, new MongoPlugin),
      PluginLoader.Builtin(HttpPlugin.Name, new HttpPlugin),
      PluginLoader.Builtin(xplat.flow.data.DataPlugin.Name, new xplat.flow.data.DataPlugin),
      PluginLoader.Builtin(xplat.flow.data.CryptoPlugin.Name, new xplat.flow.data.CryptoPlugin),
      PluginLoader.Builtin(xplat.flow.notify.NotifyPlugin.Name, new xplat.flow.notify.NotifyPlugin),
      PluginLoader.Builtin(xplat.flow.s3.S3Plugin.Name, new xplat.flow.s3.S3Plugin(Some(config.dataDir.resolve("files")))),
      PluginLoader.Builtin(QueuePlugin.Name, new QueuePlugin),
      PluginLoader.Builtin(StreamPlugin.Name, new StreamPlugin(extra = StreamPlugin.Extra.all(ScriptNodes.streamExtra, MongoNodes.streamExtra, DbNodes.streamExtra, xplat.flow.data.DataNodes.streamExtra), files = Some(config.dataDir.resolve("files")))),
      PluginLoader.Builtin(AiPlugin.Name, new AiPlugin(cassettes)),
      PluginLoader.Builtin(xplat.flow.auth.AuthPlugin.Name, new xplat.flow.auth.AuthPlugin)
    )
  }

  /** One line of the start log for a plugin. */
  private def describe(s: PluginStatus): String = {
    val who = s.manifest.fold(s.dir)(m => if (s.builtin) s"${m.name} (built-in)" else s"${m.name} ${m.version}")
    s.state match {
      case PluginStatus.State.Loaded(kinds, _, entities, triggers) =>
        s"plugin $who: ${(kinds ++ entities.map(e => s"entity $e") ++ triggers.map(t => s"$t triggers")).mkString(", ")}"
      case PluginStatus.State.Failed(reason)   => s"plugin $who NOT loaded: $reason"
    }
  }

  /** @param entities
    *   entities of the business model defined in code (with the DSL of `xplat.flow.entity.dsl`): they are offered like the ones
    *   edited in the UI, but cannot be changed there.
    */
  def resource[F[_]: Async: Console](config: ServerConfig, entities: List[EntityDef] = Nil): Resource[F, Server] =
    for {
      host <- Resource.eval(Async[F].fromOption(Host.fromString(config.host), new IllegalArgumentException(s"not a host: '${config.host}'")))
      port <- Resource.eval(Async[F].fromOption(Port.fromInt(config.port), new IllegalArgumentException(s"not a port: ${config.port}")))
      // The server's container of services: everything is a service of a plugin in it, the stores and the engine too (the core
      // plugins), and each run of a flow gets a scope of it (see RunScope).
      services <- Container[F]
      plugins <- PluginLoader.load[F](
        PluginLoader.Settings(config.pluginsDirectory, config.pluginsStrict),
        FlowPlugin.Context.of[F](services),
        ConnectionKind.defaults.map(_.kind).toSet,
        line => Console[F].errorln(line),
        corePlugins(config, entities) ++ builtins(config)
      )
      _ <- Resource.eval(plugins.statuses.traverse_(s => Console[F].println(describe(s))))
      _ <- Resource.eval(Console[F].println("script.scala is on: its code runs in the server without a sandbox").whenA(config.scalaNodes))
      _ <- Resource.make(services.provide(Key.declare(HttpKeys.Plugins).pure[F](io.circe.Encoder[List[PluginStatus]].apply(plugins.statuses))))(_.remove)
      // What the plugins run once all of them are installed: the clock, the consumers of the triggers...
      _ <- plugins.start
      app <- Resource.eval(services.get(HttpKeys.App[F]))
      _ <- Resource.eval(
        if (config.users.isEmpty) Console[F].println("WARNING: no users (--users / FLOW_USERS): the UI and the API are open to anyone who reaches the server")
        else Console[F].println(s"login required: ${config.users.size} user(s)")
      )
      server <- EmberServerBuilder
        .default[F]
        .withHost(host)
        .withPort(port)
        .withHttpApp(app.orNotFound)
        // Streams of events that are open should not keep a stop waiting.
        .withShutdownTimeout(3.seconds)
        .build
    } yield server

  /** The core plugins of the server: the stores, the engine, the triggers and the HTTP API. They are installed by what they
    * require, like any other; the extensions do not require them, because they only use what they publish once the server runs.
    */
  private[server] def corePlugins(config: ServerConfig, entities: List[EntityDef] = Nil): List[PluginLoader.Builtin] =
    List(
      PluginLoader.Builtin(xplat.flow.server.core.PersistencePlugin.Name, new xplat.flow.server.core.PersistencePlugin(config, entities)),
      PluginLoader.Builtin(xplat.flow.server.core.ConnectionsPlugin.Name, new xplat.flow.server.core.ConnectionsPlugin),
      PluginLoader.Builtin(xplat.flow.server.core.EnginePlugin.Name, new xplat.flow.server.core.EnginePlugin),
      PluginLoader.Builtin(xplat.flow.server.core.TriggersPlugin.Name, new xplat.flow.server.core.TriggersPlugin),
      PluginLoader.Builtin(xplat.flow.server.core.ApiPlugin.Name, new xplat.flow.server.core.ApiPlugin)
    )
}
