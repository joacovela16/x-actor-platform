package xplat.flow.nodes

import cats.effect.{IO, Ref}
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._

class ForEachRunnerTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)

  /** Doubles `item`; fails for 3. Records the most runs at a time. */
  private final class Doubler(active: Ref[IO, Int], peak: Ref[IO, Int]) extends FlowRunner[IO] {
    def run(flowId: String, revision: Option[Int], inputs: Map[String, Json], wait: Boolean, caller: FlowRunner.Caller): IO[FlowRunner.Result] =
      active.updateAndGet(_ + 1).flatMap(n => peak.update(math.max(_, n))) >> IO.sleep(scala.concurrent.duration.Duration(20, "ms")) >> active.update(_ - 1) >> IO {
        val n = inputs("item").asNumber.flatMap(_.toInt).get
        if (n == 3) FlowRunner.Failed("three")
        else FlowRunner.Finished(Map("double" -> Json.fromInt(n * 2), "i" -> inputs.getOrElse("i", Json.Null), "k" -> inputs.getOrElse("k", Json.Null)), Some(s"child-$n"))
      }
  }

  private def run(params: String, state: String): (NodeOutput, Int) =
    (for {
      active <- Ref.of[IO, Int](0)
      peak <- Ref.of[IO, Int](0)
      out <- new ForEachRunner[IO](new Doubler(active, peak)).run(NodeInput(json(params), json(state), instanceId = "inst", nodeId = "each"))
      p <- peak.get
    } yield (out, p)).unsafeRunSync()

  "runs the flow for each item, in order, at most concurrency at a time" in {
    val (out, peak) = run("""{"flowId":"f","items":"xs","indexInput":"i","inputs":{"k":"key"},"concurrency":2}""", """{"xs":[1,2,4,5],"key":"K"}""")
    out.values(ForEachNode.Results) shouldBe json("""[{"double":2,"i":0,"k":"K"},{"double":4,"i":1,"k":"K"},{"double":8,"i":2,"k":"K"},{"double":10,"i":3,"k":"K"}]""")
    peak should be <= 2
    out.info("children") shouldBe json("""["child-1","child-2","child-4","child-5"]""")
  }

  "a run that fails makes it fail, unless continueOnError" in {
    run("""{"flowId":"f","items":"xs"}""", """{"xs":[1,3]}""")._1.error.get should include("three")
    val (out, _) = run("""{"flowId":"f","items":"xs","continueOnError":true}""", """{"xs":[1,3]}""")
    out.values(ForEachNode.Results).asArray.get(1) shouldBe json("""{"error":"three"}""")
  }

  "a path that is not a list fails" in {
    run("""{"flowId":"f","items":"xs"}""", """{"xs":1}""")._1.failed shouldBe true
  }
}
