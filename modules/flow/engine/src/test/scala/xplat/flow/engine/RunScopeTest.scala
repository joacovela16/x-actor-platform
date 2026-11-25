package xplat.flow.engine

import cats.effect.{IO, Resource}
import io.circe.Json
import xplat.core.io.actor.IOActorSystem
import xplat.di.{Container, Key}
import xplat.flow.model._
import xplat.flow.nodes.{HttpInNode, RunScope, RunVars, ScopedNodeType}

/** Each run, durable or ephemeral, has a container of its own, a scope of the server's: the nodes share variables in it and see
  * the server's services.
  */
class RunScopeTest extends EngineSpec {

  private val Hits = RunVars.Var[Int]("hits")
  private val Greeting: Key.Single[String] = Key.single[String]("test.greeting")
  /** What a plugin gives each run: made again in each, from what the run is. */
  private val Tag: Key.Single[String] = Key.single[String]("test.tag")

  /** Counts in the variable `hits` of its run, and writes what it sees: the count, the mode, the run and the server's greeting. */
  private object Count extends ScopedNodeType[IO] {
    val descriptor: NodeDescriptor = NodeDescriptor("test.count", "Test", "Count")
    def run(input: NodeInput): IO[NodeOutput] = IO.pure(NodeOutput.failed("there is no run"))
    def run(input: NodeInput, scope: Container[IO]): IO[NodeOutput] =
      for {
        vars <- scope.get(RunScope.Vars[IO])
        hits <- vars.update(Hits, 0)(_ + 1)
        run <- scope.get(RunScope.Run)
        greeting <- RunScope.find(scope, Greeting)
        tag <- RunScope.find(scope, Tag)
      } yield NodeOutput.ok(
        Map(
          "hits" -> Json.fromInt(hits),
          "mode" -> Json.fromString(if (run.mode == FlowMode.Ephemeral) "ephemeral" else "durable"),
          "run" -> Json.fromString(run.runId),
          "greeting" -> greeting.fold(_ => Json.Null, Json.fromString),
          "tag" -> tag.fold(_ => Json.Null, Json.fromString)
        )
      )
  }

  private def count(id: String): NodeDef =
    NodeDef(id, "test.count", Json.obj(), List("hits", "mode", "run", "greeting", "tag").map(n => OutputDecl(n, path(s"out.$n"), DataType.AnyJson)))

  private def withServices[A](f: FlowEngine[IO] => IO[A]): IO[A] =
    (for {
      services <- Container[IO]
      _ <- Resource.eval(services.provide(Key.declare(Greeting).pure[IO]("hola")))
      system <- IOActorSystem[IO]("scopes")
    } yield (services, system)).use { case (services, system) =>
      InMemoryJournal.make[IO].flatMap(journal => ActorFlowEngine.make[IO](system, journal, List(Count), services = Some(services), runServices = List(Key.declare(Tag).dependsOn(RunScope.Run).pure[IO]((r: RunScope.RunInfo) => s"tag-${r.runId}")))).flatMap(f)
    }

  "the nodes of a durable instance share its variables, and two instances do not share theirs" in withServices { engine =>
    val f = flow("twice", List(count("a"), count("b")), List(edge("a", "b")))
    for {
      one <- run(engine, f)
      two <- run(engine, f)
      s1 <- finished(engine, one)
      s2 <- finished(engine, two)
    } yield {
      valueAt(s1, "out.hits") shouldBe Some(Json.fromInt(2))
      valueAt(s2, "out.hits") shouldBe Some(Json.fromInt(2))
      valueAt(s1, "out.mode") shouldBe Some(Json.fromString("durable"))
      valueAt(s1, "out.run") shouldBe Some(Json.fromString(one))
      valueAt(s1, "out.greeting") shouldBe Some(Json.fromString("hola"))
      valueAt(s1, "out.tag") shouldBe Some(Json.fromString(s"tag-$one"))
      valueAt(s2, "out.tag") shouldBe Some(Json.fromString(s"tag-$two"))
    }
  }

  "an ephemeral run has its container too, the same way" in withServices { engine =>
    val in = NodeDef("in", HttpInNode.Kind, Json.obj("path" -> Json.fromString("x")), List(OutputDecl("request", path("request"), HttpInNode.RequestType)))
    val f = FlowDef("api", "API", List(in, count("a"), count("b")), List(edge("in", "a"), edge("a", "b")))
    save(engine, f).flatMap(saved => engine.runEphemeral(saved, "in", Json.obj(), "api:1")).map { r =>
      r.error shouldBe None
      path("out.hits").get(r.state) shouldBe Some(Json.fromInt(2))
      path("out.mode").get(r.state) shouldBe Some(Json.fromString("ephemeral"))
      path("out.greeting").get(r.state) shouldBe Some(Json.fromString("hola"))
      path("out.tag").get(r.state) shouldBe Some(Json.fromString("tag-api:1"))
    }
  }
}
