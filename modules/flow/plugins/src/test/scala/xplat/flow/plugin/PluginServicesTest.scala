package xplat.flow.plugin

import cats.effect.IO
import cats.effect.kernel.{Async, Resource}
import cats.effect.unsafe.implicits.global
import cats.syntax.all._
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.di.{Container, Key, Service}
import xplat.flow.nodes.{ClientPool, Connections}
import xplat.flow.plugin.PluginStatus.State

import java.net.URL
import java.nio.file.{Files, Paths}
import scala.io.Source

/** Plugins that publish services in the two levels of the container, that require each other, and whose class loaders share
  * what the required ones export.
  */
class PluginServicesTest extends AnyFreeSpec with Matchers {

  private val Greeting: Key.Single[String] = Key.single[String]("a.greeting")
  private val Shout: Key.Single[String] = Key.single[String]("b.shout")
  private val PerRun: Key.Single[String] = Key.single[String]("a.per-run")
  private val Nobody: Key.Single[String] = Key.single[String]("nobody.publishes")

  /** Publishes a greeting, and something for each run. */
  private object A extends FlowPlugin {
    override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
      Resource.pure(FlowPlugin.Installed(Nil, services = List(Key.declare(Greeting).pure[F]("hola")), perRun = List(Key.declare(PerRun).pure[F]("run"))))
  }

  /** Uses the greeting of A: reads it when it is installed, and publishes a service built on it. */
  private final class B(seen: java.util.concurrent.atomic.AtomicReference[String], requiresA: Boolean = true) extends FlowPlugin {
    override def requires: List[String] = if (requiresA) List("a") else Nil
    override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
      Resource.eval(context.services.get.has(Greeting)).flatMap { has =>
        val read: F[Unit] = if (has) Async[F].flatMap(context.services.get.get(Greeting))(g => Async[F].delay(seen.set(g))) else Async[F].unit
        Resource.eval(read).map(_ => FlowPlugin.Installed(Nil, services = List(Key.declare(Shout).dependsOn(Greeting).pure[F]((g: String) => g.toUpperCase))))
      }
  }

  /** Publishes a service that needs a key nobody publishes. */
  private object Broken extends FlowPlugin {
    override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
      Resource.pure(FlowPlugin.Installed(Nil, services = List(Key.declare(Shout).dependsOn(Nobody).pure[F](identity))))
  }

  private def load[A](builtins: List[PluginLoader.Builtin])(f: (PluginLoader.Loaded[IO], Container[IO]) => IO[A]): A =
    Container[IO]
      .flatMap { services =>
        val context = FlowPlugin.Context.basic[IO](Connections.none[IO](IO.pure), null.asInstanceOf[ClientPool[IO]]).copy(services = Some(services))
        PluginLoader.load[IO](PluginLoader.Settings(Paths.get("/does/not/exist")), context, Set.empty, _ => IO.unit, builtins).evalMap(f(_, services))
      }
      .use(IO.pure)
      .unsafeRunSync()

  "a plugin sees what the plugins it requires published, and publishes services built on them" in {
    val seen = new java.util.concurrent.atomic.AtomicReference[String]("")
    val (shout, perRun) = load(List(PluginLoader.Builtin("a", A), PluginLoader.Builtin("b", new B(seen)))) { (loaded, services) =>
      services.get(Shout).map(_ -> loaded.perRun.map(_.key.name))
    }
    seen.get shouldBe "hola"
    shout shouldBe "HOLA"
    perRun shouldBe List("a.per-run")
  }

  "a plugin of the server whose required plugins are not there stops the start" in {
    val seen = new java.util.concurrent.atomic.AtomicReference[String]("")
    val e = the[Exception] thrownBy load(List(PluginLoader.Builtin("b", new B(seen))))((_, _) => IO.unit)
    e.getMessage should include("requires a")
  }

  "services that need keys nobody publishes are refused, with the keys" in {
    val e = the[Exception] thrownBy load(List(PluginLoader.Builtin("broken", Broken)))((_, _) => IO.unit)
    e.getMessage should (include("nobody.publishes") and include("requires"))
  }

  "what a plugin publishes is removed when the plugins are released" in {
    Container[IO]
      .use { services =>
        val context = FlowPlugin.Context.basic[IO](Connections.none[IO](IO.pure), null.asInstanceOf[ClientPool[IO]]).copy(services = Some(services))
        PluginLoader.load[IO](PluginLoader.Settings(Paths.get("/does/not/exist")), context, Set.empty, _ => IO.unit, List(PluginLoader.Builtin("a", A))).use(_ => services.has(Greeting)).flatMap { during =>
          services.has(Greeting).map(after => (during, after))
        }
      }
      .unsafeRunSync() shouldBe ((true, false))
  }

  "a class loader takes from the plugins it requires the packages they export, so both see the same class" in {
    val jar: URL = {
      val s = Source.fromResource("example-plugin.path")
      try Paths.get(s.mkString.trim).toUri.toURL
      finally s.close()
    }
    val parent = classOf[FlowPlugin].getClassLoader
    val name = "xplat.flow.example.ExamplePlugin"
    val a = new PluginClassLoader("a", Array(jar), parent)
    // B brings its own copy of the same jar: without the export it loads its own class, with it the one of A.
    val alone = new PluginClassLoader("b", Array(jar), parent)
    val sharing = new PluginClassLoader("b", Array(jar), parent, List(PluginClassLoader.Export("a", List("xplat.flow.example."), a)))
    val fromA = a.loadClass(name)
    (alone.loadClass(name) eq fromA) shouldBe false
    (sharing.loadClass(name) eq fromA) shouldBe true
    // What is not exported stays its own.
    val other = new PluginClassLoader("b", Array(jar), parent, List(PluginClassLoader.Export("a", List("com.nothing."), a)))
    (other.loadClass(name) eq fromA) shouldBe false
    List(a, alone, sharing, other).foreach(_.close())
    succeed
  }

  "a plugin is installed after those it requires, wherever it is in the list, and its start runs once all are installed" in {
    val order = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    final class Recording(name: String, override val requires: List[String] = Nil) extends FlowPlugin {
      override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
        Resource.eval(Async[F].delay(order.add(s"install $name"))).as(FlowPlugin.Installed[F](Nil, start = Some(Resource.eval(Async[F].delay(order.add(s"start $name")).void))))
    }
    load(List(PluginLoader.Builtin("ext", new Recording("ext", List("core"))), PluginLoader.Builtin("core", new Recording("core")))) {
      (loaded, _) => loaded.start.use_
    }
    order.toArray.toList shouldBe List("install core", "install ext", "start core", "start ext")
  }
}
