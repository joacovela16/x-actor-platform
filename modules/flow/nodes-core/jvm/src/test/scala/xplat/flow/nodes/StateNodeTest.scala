package xplat.flow.nodes

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._

class StateNodeTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)

  private val (kv, locks) = (KvStore.memory[IO].unsafeRunSync(), Locks.memory[IO].unsafeRunSync())
  private val nodes = StateNode.all[IO](kv, locks).map(n => n.descriptor.kind -> n).toMap

  private def run(kind: String, params: String, state: String = "{}", instance: String = "i1"): NodeOutput =
    nodes(kind).run(NodeInput(json(params), json(state), instanceId = instance)).unsafeRunSync()

  "every kind has a node" in {
    nodes.keySet shouldBe StateDescriptors.all.map(_.kind).toSet
  }

  "variables of the run are shared by the nodes that get the same container" in {
    val scope = xplat.di.Container[IO].flatMap(c => RunScope.open[IO](c, RunScope.RunInfo("f", 1, "r", FlowMode.Durable))).allocated.map(_._1).unsafeRunSync()
    def scoped(kind: String, params: String) = nodes(kind).asInstanceOf[ScopedNodeType[IO]].run(NodeInput(json(params), json("""{"a":{"b":2}}""")), scope).unsafeRunSync()
    scoped("vars.get", """{"name":"x"}""").port shouldBe StateDescriptors.Missing
    scoped("vars.set", """{"name":"x","value":{"n":"${state.a.b}"}}""")
    scoped("vars.get", """{"name":"x"}""").values(StateDescriptors.Value) shouldBe json("""{"n":2}""")
    scoped("vars.incr", """{"name":"c","by":5}""").values(StateDescriptors.Value) shouldBe Json.fromInt(5)
    scoped("vars.incr", """{"name":"c"}""").values(StateDescriptors.Value) shouldBe Json.fromInt(6)
    scoped("vars.incr", """{"name":"x"}""").failed shouldBe true
  }

  "keys shared by every run, once per key, with counters" in {
    run("kv.set", """{"key":"seen:${state.id}","value":true,"onlyIfAbsent":true}""", """{"id":7}""").port shouldBe Port.Out
    run("kv.set", """{"key":"seen:${state.id}","value":true,"onlyIfAbsent":true}""", """{"id":7}""").port shouldBe StateDescriptors.Exists
    run("kv.get", """{"key":"seen:7"}""").port shouldBe StateDescriptors.Found
    run("kv.incr", """{"key":"n"}""").values(StateDescriptors.Value) shouldBe Json.fromInt(1)
    run("kv.incr", """{"key":"n","by":2}""").values(StateDescriptors.Value) shouldBe Json.fromInt(3)
    run("kv.delete", """{"key":"seen:7"}""")
    run("kv.get", """{"key":"seen:7"}""").port shouldBe StateDescriptors.Missing
  }

  "a key expires" in {
    run("kv.set", """{"key":"t","value":1,"ttl":"1s"}""")
    run("kv.get", """{"key":"t"}""").port shouldBe StateDescriptors.Found
    Thread.sleep(1100)
    run("kv.get", """{"key":"t"}""").port shouldBe StateDescriptors.Missing
  }

  "a lock is held by one instance until it releases it or the lease ends" in {
    run("lock.acquire", """{"key":"acc:1"}""", instance = "a").port shouldBe StateDescriptors.Acquired
    run("lock.acquire", """{"key":"acc:1","wait":"1s"}""", instance = "b").port shouldBe StateDescriptors.Busy
    run("lock.acquire", """{"key":"acc:1"}""", instance = "a").port shouldBe StateDescriptors.Acquired
    run("lock.release", """{"key":"acc:1"}""", instance = "a")
    run("lock.acquire", """{"key":"acc:1"}""", instance = "b").port shouldBe StateDescriptors.Acquired
    run("lock.acquire", """{"key":"short","lease":"1s"}""", instance = "a")
    run("lock.acquire", """{"key":"short","wait":"2s"}""", instance = "b").port shouldBe StateDescriptors.Acquired
  }
}
