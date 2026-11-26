package xplat.flow.server.core

import xplat.di.Container

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import xplat.core.io.actor.IOActorSystem
import xplat.core.persistence.api.Journal
import xplat.di.Key.declare
import xplat.extensions.persistence.mongodb.{MongoConfig, MongoPersistence}
import xplat.extensions.persistence.sqlite.SqlitePersistence
import xplat.flow.engine.{EngineKeys, InMemoryJournal}
import xplat.flow.entity.EntityDef
import xplat.flow.http.{HttpKeys, JsonSlot, JsonStateStore}
import xplat.flow.plugin.{FlowKeys, FlowPlugin}
import xplat.flow.server.{MongoState, ServerConfig, ServerKeys}

/** The core plugin `persistence`: the configuration of the server, where its stores keep what they have (files of the data
  * directory, or MongoDB), the journal of the instances and the actors. Everything else is built on these.
  */
final class PersistencePlugin(config: ServerConfig, entities: List[EntityDef] = Nil) extends FlowPlugin {

  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] = {
    val inFiles = config.database == ServerConfig.Database.Sqlite
    val inMongo = config.database == ServerConfig.Database.Mongo
    // The definitions, triggers and connections go where the instances go: files of the data directory, or MongoDB.
    val slots: Resource[F, HttpKeys.Slots[F]] =
      for {
        _ <- Resource.eval(Async[F].blocking(java.nio.file.Files.createDirectories(config.dataDir)).whenA(inFiles))
        state <- if (inMongo) MongoState.resource[F](config.mongo.uri, config.mongo.database, "flow_state").map(Some(_)) else Resource.pure[F, Option[MongoState[F]]](None)
      } yield (name: String, restricted: Boolean) =>
        state.map(_.slot(name)).orElse(Option.when(inFiles)(JsonSlot.file[F](config.dataDir.resolve(s"$name.json"), restricted)))
    val journal: Resource[F, Journal[F]] = config.database match {
      case ServerConfig.Database.Sqlite =>
        Resource.eval(Async[F].blocking(java.nio.file.Files.createDirectories(config.dataDir))) >> SqlitePersistence.resource[F](config.dataDir.resolve("flow.db")).map(_.journal)
      case ServerConfig.Database.Mongo  => MongoPersistence.resource[F](MongoConfig(config.mongo.uri, config.mongo.database, collectionPrefix = "flow_")).map(_.journal)
      case ServerConfig.Database.Memory => Resource.eval(InMemoryJournal.make[F].map(j => j: Journal[F]))
    }
    Resource.pure(
      FlowPlugin.Installed[F](
        Nil,
        services = List(
          ServerKeys.Config.pure[F](config),
          ServerKeys.CodeEntities.pure[F](entities),
          HttpKeys.Slots[F].resource[F](slots),
          EngineKeys.System[F].resource[F](IOActorSystem[F]("flow")),
          EngineKeys.Journal[F].resource[F](journal),
          // What nodes keep across restarts: the checkpoints of the operators of stream segments.
          FlowKeys.State[F].dependsOn(HttpKeys.Slots[F]).eval[F](slot => JsonStateStore.inSlot[F](slot("node-state", false)))
        )
      )
    )
  }
}

object PersistencePlugin {
  val Name: String = "persistence"
}
