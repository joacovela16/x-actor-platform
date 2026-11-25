package xplat.flow.mongo

import cats.effect.IO
import cats.effect.kernel.{Async, Resource}
import cats.effect.unsafe.implicits.global
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.di.Container
import xplat.flow.mongo.api.{MongoKeys, MongoPool}
import xplat.flow.nodes.{ClientPool, Connections}
import xplat.flow.plugin.{FlowPlugin, PluginLoader}

import java.nio.file.Paths

/** The plugin `mongo` publishes its pool, and a plugin that requires it finds it by its key. Nothing connects to a database. */
class MongoServicesTest extends AnyFreeSpec with Matchers {

  /** A plugin that uses the pool of `mongo`: it knows the key because it depends on `flow-nodes-mongo-api`. */
  private final class UsesMongo(found: java.util.concurrent.atomic.AtomicReference[AnyRef]) extends FlowPlugin {
    override def requires: List[String] = List(MongoKeys.Plugin)
    override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
      Resource.eval(Async[F].flatMap(context.services.get.get(MongoKeys.Pool[F]))((p: MongoPool[F]) => Async[F].delay(found.set(p)))).map(_ => FlowPlugin.Installed[F](Nil))
  }

  "a plugin that requires mongo gets its pool from the global container" in {
    val found = new java.util.concurrent.atomic.AtomicReference[AnyRef](null)
    val published = (for {
      services <- Container[IO]
      clients <- ClientPool.make[IO]()
      context = FlowPlugin.Context.basic[IO](Connections.none[IO](IO.pure), clients).copy(services = Some(services))
      _ <- PluginLoader.load[IO](
        PluginLoader.Settings(Paths.get("/does/not/exist")),
        context,
        Set.empty,
        _ => IO.unit,
        List(PluginLoader.Builtin(MongoPlugin.Name, new MongoPlugin), PluginLoader.Builtin("uses-mongo", new UsesMongo(found)))
      )
      pool <- Resource.eval(services.get(MongoKeys.Pool[IO]))
    } yield pool).use(IO.pure).unsafeRunSync()
    found.get should be theSameInstanceAs published
  }
}
