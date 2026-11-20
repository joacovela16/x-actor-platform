package xplat.flow.model

import io.circe.Json
import io.circe.syntax._
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers

class FlowModeTest extends AnyFreeSpec with Matchers {

  private def path(text: String): StatePath = StatePath.parse(text).toOption.get

  private val any = NodeDescriptor(kind = "t.any", category = "T", label = "Any", config = ConfigSchema(List(ConfigSchema.Field("read", DataType.Str, required = false))),
    reads = p => p.hcursor.get[String]("read").toOption.map(r => StateRead(path(r), DataType.AnyJson)).toList)
  private val waits = NodeDescriptor(kind = "t.waits", category = "T", label = "Waits", durability = Durability.Durable)
  private val entry = NodeDescriptor(kind = "t.entry", category = "T", label = "Entry", durability = Durability.Ephemeral, inputs = _ => Nil)
  private val call = NodeDescriptor(kind = "t.call", category = "T", label = "Call", config = ConfigSchema(List(ConfigSchema.Field("flowId", DataType.Str))),
    calls = p => p.hcursor.get[String]("flowId").toOption.map(f => FlowCall(f, None, Map.empty, waits = true, transient = Map("token" -> path("req.token"), "other" -> path("req.token")))))
  private val catalog = new NodeCatalog(List(any, waits, entry, call))

  private def codes(flow: FlowDef, flows: FlowResolver = FlowResolver.empty): List[String] = FlowValidator.validate(flow, catalog, flows).map(_.code)

  "a node that waits cannot be in an ephemeral flow, nor a way in of a request in a durable one" in {
    codes(FlowDef("e", "E", List(NodeDef("w", "t.waits")), mode = FlowMode.Ephemeral)) shouldBe List("needs-durable-flow")
    codes(FlowDef("d", "D", List(NodeDef("i", "t.entry")))) shouldBe List("needs-ephemeral-flow")
    codes(FlowDef("e", "E", List(NodeDef("i", "t.entry"), NodeDef("a", "t.any")), List(Edge("i", "a")), mode = FlowMode.Ephemeral)) shouldBe Nil
  }

  "the transient values are under transient., only in durable flows, and the nodes can read them" in {
    val ok = FlowDef("d", "D", List(NodeDef("a", "t.any", Json.obj("read" -> "transient.token".asJson))), transient = List(OutputDecl("token", path("transient.token"), DataType.Str)))
    codes(ok) shouldBe Nil
    codes(ok.copy(transient = List(OutputDecl("token", path("token"), DataType.Str)))) should contain("invalid-transient")
    codes(ok.copy(mode = FlowMode.Ephemeral)) should contain("invalid-transient")
  }

  "a flow cannot call an ephemeral one, and gives only the transient values that the callee declares" in {
    val callee = FlowDef("callee", "C", Nil, transient = List(OutputDecl("token", path("transient.token"), DataType.Str)))
    val caller = FlowDef("caller", "C", List(NodeDef("c", "t.call", Json.obj("flowId" -> "callee".asJson))), inputs = List(OutputDecl("req", path("req"), DataType.Obj(Map("token" -> DataType.Str)))))
    codes(caller, FlowResolver.of(List(callee))) shouldBe List("unknown-flow-transient")
    codes(caller, FlowResolver.of(List(callee.copy(transient = Nil, mode = FlowMode.Ephemeral)))) shouldBe List("calls-ephemeral-flow")
  }

  "the mode and the transient values are written only when they are not the default" in {
    val plain = FlowDef("d", "D", Nil)
    plain.asJson.hcursor.downField("mode").succeeded shouldBe false
    val eph = plain.copy(mode = FlowMode.Ephemeral)
    eph.asJson.as[FlowDef] shouldBe Right(eph)
  }
}
