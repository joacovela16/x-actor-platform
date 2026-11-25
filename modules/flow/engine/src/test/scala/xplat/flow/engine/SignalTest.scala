package xplat.flow.engine

import cats.effect.IO
import io.circe.Json
import xplat.flow.engine.AuditEntry.{Decision, NodeWaiting}
import xplat.flow.engine.InstanceState.{NodeStatus, Status}
import xplat.flow.model._

/** `core.await-event`: an instance that waits for a signal from outside, and `core.wait`. */
class SignalTest extends EngineSpec {

  private def await(id: String, params: String): NodeDef =
    NodeDef(id, "core.await-event", json(params), List(OutputDecl(NodeOutput.SignalValue, path("approval"), DataType.AnyJson)))

  private val approval = flow(
    "approval",
    List(step("a"), await("w", """{"signal":"approved"}"""), step("yes"), step("late")),
    List(edge("a", "w"), edge("w", "yes", "event"), edge("w", "late", "timeout"))
  )

  "an instance waits for its signal and goes on with the payload" in
    withEngine { (engine, _) =>
      for {
        id <- run(engine, approval)
        waiting <- awaitUntil(engine.status(id))(_.exists(_.nodes("w").signal.isDefined))
        wrong <- engine.signal(id, "rejected", Json.obj())
        got <- engine.signal(id, "approved", json("""{"by":"ana"}"""))
        done <- finished(engine, id)
        again <- engine.signal(id, "approved", Json.obj())
        trail <- engine.audit(id).map(_.get.entries)
      } yield {
        status(waiting.get, "w") shouldBe NodeStatus.Running
        waiting.get.nodes("w").fireAt shouldBe None
        wrong shouldBe 0
        got shouldBe 1
        again shouldBe 0
        done.status shouldBe Status.Succeeded
        valueAt(done, "approval") shouldBe Some(json("""{"by":"ana"}"""))
        status(done, "yes") shouldBe NodeStatus.Succeeded
        status(done, "late") shouldBe NodeStatus.Dead
        trail.collect { case w: NodeWaiting => w.decision } shouldBe List(Decision.AwaitingSignal("approved", None))
      }
    }

  "without the signal in time it goes through timeout" in
    withEngine { (engine, _) =>
      val f = approval.copy(id = "approval-timeout", nodes = approval.nodes.map(n => if (n.id == "w") await("w", """{"signal":"approved","timeout":"1s"}""") else n))
      for {
        id <- run(engine, f)
        done <- finished(engine, id)
      } yield {
        status(done, "late") shouldBe NodeStatus.Succeeded
        status(done, "yes") shouldBe NodeStatus.Dead
        valueAt(done, "approval") shouldBe None
      }
    }

  "a signal to an instance that does not exist fails" in
    withEngine { (engine, _) =>
      engine.signal("ghost", "x", Json.obj()).attempt.map(_.left.toOption.get shouldBe a[FlowEngine.InstanceNotFound])
    }

  "core.wait waits for a duration and goes on" in
    withEngine { (engine, _) =>
      for {
        id <- run(engine, flow("waits", List(NodeDef("w", "core.wait", json("""{"duration":"1s"}""")), step("b")), List(edge("w", "b"))))
        waiting <- awaitUntil(engine.status(id))(_.exists(_.nodes("w").fireAt.isDefined))
        done <- finished(engine, id)
      } yield {
        status(waiting.get, "b") shouldBe NodeStatus.Pending
        status(done, "b") shouldBe NodeStatus.Succeeded
      }
    }

  "the simulator gives the signal at once" in
    withEngine { (engine, _) =>
      engine.simulate(approval, Json.obj(), Map.empty).map { t =>
        path("approval").get(t.state) shouldBe Some(Json.obj())
      }
    }
}
