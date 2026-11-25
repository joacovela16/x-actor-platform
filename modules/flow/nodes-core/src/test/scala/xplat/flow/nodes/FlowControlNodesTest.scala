package xplat.flow.nodes

import cats.Id
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._

class FlowControlNodesTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)
  private def input(params: String, state: String = "{}", now: Long = 1000L) = NodeInput(json(params), json(state), now = now)

  "core.wait" - {
    "waits for a duration from now" in {
      new WaitNode[Id].run(input("""{"duration":"2m"}""")).suspendUntil shouldBe Some(1000L + 120000L)
    }
    "waits until a moment of the state, in milliseconds or ISO-8601" in {
      new WaitNode[Id].run(input("""{"until":"${state.at}"}""", """{"at":5000}""")).suspendUntil shouldBe Some(5000L)
      new WaitNode[Id].run(input("""{"until":"${state.at}"}""", """{"at":"2026-11-20T10:00:00Z"}""")).suspendUntil shouldBe Some(1795168800000L)
      new WaitNode[Id].run(input("""{"until":"${state.at}"}""", """{"at":"2026-11-20T11:00:00.250+01:00"}""")).suspendUntil shouldBe Some(1795168800250L)
    }
    "needs one of them, and a valid value" in {
      WaitNode.descriptor.checkParams(json("{}")) should not be empty
      WaitNode.descriptor.checkParams(json("""{"duration":"soon"}""")) should not be empty
      new WaitNode[Id].run(input("""{"until":"${state.at}"}""", """{"at":"tomorrow"}""")).failed shouldBe true
    }
    "parses dates as java.time does" in {
      WaitNode.iso("1970-01-01") shouldBe Some(0L)
      WaitNode.iso("2000-02-29T00:00:00Z") shouldBe Some(java.time.Instant.parse("2000-02-29T00:00:00Z").toEpochMilli)
      WaitNode.iso("1969-12-31T23:59:59Z") shouldBe Some(-1000L)
      WaitNode.iso("2025-02-29") shouldBe None
    }
  }

  "core.await-event waits for its signal, with a timeout if it has one" in {
    val out = new AwaitEventNode[Id].run(input("""{"signal":"approved","timeout":"1h"}"""))
    out.signal shouldBe Some("approved")
    out.suspendUntil shouldBe Some(1000L + 3600000L)
    out.port shouldBe AwaitEventNode.Timeout
    new AwaitEventNode[Id].run(input("""{"signal":"approved"}""")).suspendUntil shouldBe None
    AwaitEventNode.descriptor.checkParams(json("""{"signal":"has spaces"}""")) should not be empty
  }

  "core.switch" - {
    val params = """{"value":{"path":"country"},"cases":[{"port":"es","equals":"ES"},{"port":"big","when":{"gt":[{"path":"total"},100]}}]}"""
    "takes the first case that matches, else default" in {
      new SwitchNode[Id].run(input(params, """{"country":"ES","total":500}""")).port shouldBe "es"
      new SwitchNode[Id].run(input(params, """{"country":"FR","total":500}""")).port shouldBe "big"
      new SwitchNode[Id].run(input(params, """{"country":"FR","total":5}""")).port shouldBe SwitchNode.Default
    }
    "has a port for each case and default" in {
      SwitchNode.descriptor.portNames(json(params)) shouldBe List("es", "big", "default", Port.Error)
    }
    "rejects repeated ports and cases without a condition" in {
      SwitchNode.descriptor.checkParams(json("""{"cases":[{"port":"a","when":true},{"port":"a","when":true}]}""")) should not be empty
      SwitchNode.descriptor.checkParams(json("""{"cases":[{"port":"a"}]}""")) should not be empty
    }
  }

  "core.set computes each value" in {
    val out = new SetNode[Id].run(input("""{"values":{"count":{"add":[{"path":"count","default":0},1]},"name":"x"}}""", """{"count":2}"""))
    out.values shouldBe Map("count" -> Json.fromInt(3), "name" -> Json.fromString("x"))
    SetNode.descriptor.defaultOutputs(json("""{"values":{"a.b":1}}""")).map(_.target.render) shouldBe List("a.b")
  }

  "core.transform fills a template" in {
    val out = new TransformNode[Id].run(input("""{"template":{"id":"${state.o.id}","total":{"$expr":{"mul":[{"path":"o.n"},2]}},"tags":["${state.o.id}"]}}""", """{"o":{"id":7,"n":4}}"""))
    out.values(TransformNode.Result) shouldBe json("""{"id":7,"total":8,"tags":[7]}""")
  }

  "core.fail fails with its message" in {
    new FailNode[Id].run(input("""{"message":"order ${state.id} is empty"}""", """{"id":3}""")).error shouldBe Some("order 3 is empty")
  }
}
