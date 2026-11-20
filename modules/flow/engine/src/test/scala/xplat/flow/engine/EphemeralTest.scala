package xplat.flow.engine

import cats.effect.IO
import io.circe.Json
import io.circe.syntax._
import xplat.core.io.actor.IOActorSystem
import xplat.flow.engine.InstanceState.Status
import xplat.flow.model._
import xplat.flow.nodes.{HttpInNode, NodeType, RespondNode}

/** Ephemeral flows run in memory, and transient values reach a durable instance without reaching its journal. */
class EphemeralTest extends EngineSpec {

  /** Writes `seen`: the value at `transient.token`, as the node sees it, or "none". */
  private val sees: NodeType[IO] = new NodeType[IO] {
    val descriptor: NodeDescriptor = NodeDescriptor("test.sees", "Test", "Sees", reads = _ => List(StateRead(StatePath(List("transient", "token")), DataType.Str)))
    def run(input: NodeInput): IO[NodeOutput] =
      IO.pure(NodeOutput.ok(Map("seen" -> StatePath(List("transient", "token")).get(input.state).fold(Json.fromString("none"))(_ => Json.fromString("yes")))))
  }

  private def withEngine2[A](f: (FlowEngine[IO], Probe) => IO[A]): IO[A] =
    for {
      journal <- InMemoryJournal.make[IO]
      probe <- Probe.make
      result <- IOActorSystem[IO]("flows").use(system => ActorFlowEngine.make[IO](system, journal, List(probe.step, sees)).flatMap(f(_, probe)))
    } yield result

  private val request = Json.obj(HttpInNode.RequestKey -> Json.obj("method" -> "GET".asJson, "params" -> Json.obj("id" -> "7".asJson)))

  private val ephemeral = FlowDef(
    "api",
    "API",
    List(
      NodeDef("in", HttpInNode.Kind, Json.obj("method" -> "GET".asJson, "path" -> "orders/{id}".asJson), List(OutputDecl("request", path("request"), HttpInNode.RequestType))),
      step("a"),
      NodeDef("ok", RespondNode.Kind, Json.obj("body" -> "request.params.id".asJson)),
      NodeDef("other", HttpInNode.Kind, Json.obj("method" -> "POST".asJson, "path" -> "x".asJson), List(OutputDecl("request", path("request"), HttpInNode.RequestType))),
      step("b")
    ),
    List(edge("in", "a"), edge("a", "ok"), edge("other", "b")),
    mode = FlowMode.Ephemeral
  )

  "an ephemeral flow runs in memory from its way in, and leaves no instance" in withEngine { (engine, probe) =>
    for {
      saved <- save(engine, ephemeral)
      r <- engine.runEphemeral(saved, "in", request, "api:1")
      runsOfB <- probe.count("b")
      instance <- engine.status("api:1")
    } yield {
      r.status shouldBe Status.Succeeded
      r.first(RespondNode.Kind).map(_.nodeId) shouldBe Some("ok")
      path("out.a").get(r.state) shouldBe Some(Json.fromString("a"))
      runsOfB shouldBe 0
      instance shouldBe None
    }
  }

  "a node that fails without an error port fails the run, with its error" in withEngine { (engine, probe) =>
    for {
      saved <- save(engine, ephemeral)
      _ <- probe.breakDown("a")
      r <- engine.runEphemeral(saved, "in", request, "api:2")
    } yield {
      r.status shouldBe Status.Failed
      r.error shouldBe Some("a is broken")
      r.first(RespondNode.Kind) shouldBe None
    }
  }

  "a durable flow is not run as an ephemeral one" in withEngine { (engine, _) =>
    save(engine, flow("d", List(step("a")), Nil)).flatMap(f => engine.runEphemeral(f, "a", Json.obj(), "x").attempt).map(_.isLeft shouldBe true)
  }

  "the transient values reach the nodes of a durable instance, and never its journal or its audit" in withEngine2 { (engine, _) =>
    val callee = FlowDef(
      "callee",
      "Callee",
      List(NodeDef("s", "test.sees", outputs = List(OutputDecl("seen", path("seen"), DataType.Str)))),
      outputs = List(OutputDecl("seen", path("seen"), DataType.Str)),
      transient = List(OutputDecl("token", path("transient.token"), DataType.Str))
    )
    for {
      _ <- save(engine, callee)
      id <- engine.startWith("callee", None, Json.obj(), Json.obj("token" -> "secret-token".asJson), None, Origin.Manual())
      done <- finished(engine, id)
      audit <- engine.audit(id)
      without <- engine.start("callee", None, Json.obj(), None).flatMap(finished(engine, _))
    } yield {
      valueAt(done, "seen") shouldBe Some(Json.fromString("yes"))
      done.state.noSpaces should not include "secret-token"
      audit.get.asJson.noSpaces should not include "secret-token"
      valueAt(without, "seen") shouldBe Some(Json.fromString("none"))
    }
  }
}
