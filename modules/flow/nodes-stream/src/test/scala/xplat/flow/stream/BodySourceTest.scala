package xplat.flow.stream

import cats.effect.testing.scalatest.AsyncIOSpec
import cats.effect.{IO, Ref}
import fs2.Stream
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AsyncFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.core.io.actor.IOActorSystem
import xplat.flow.engine._
import xplat.flow.model._
import xplat.di.Key
import xplat.flow.nodes.{Connections, FlowRunner, HttpInNode, NodeType, ReadOnce, RequestBody, RunScope}
import xplat.flow.queue.{ConsumerFactory, PublisherPool}

/** The body of a request read as a stream by an ephemeral flow: after the nodes before it, once, and by every branch. */
class BodySourceTest extends AsyncFreeSpec with AsyncIOSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)
  private def path(text: String): StatePath = StatePath(text.split('.').toList)

  private val noConnections: Connections[IO] = (_: String) => IO.pure(None)
  private val noPool: PublisherPool[IO] = new PublisherPool[IO] {
    def use[A](c: Connections.Resolved, d: String, t: String)(f: xplat.core.connectors.Publisher[IO, Array[Byte]] => IO[A]): IO[A] = IO.raiseError(new IllegalStateException("no pool"))
  }
  private val noConsumers: ConsumerFactory[IO] = (_, _, _) => throw new IllegalStateException("no consumers")

  private def withEngine[A](f: FlowEngine[IO] => IO[A]): IO[A] =
    for {
      journal <- InMemoryJournal.make[IO]
      metrics <- SegmentMetrics.inMemory[IO]
      nodes = (runner: FlowRunner[IO]) => {
        val all = StreamNodes.types[IO](noConnections, noConsumers, noPool, runner)
        (new SegmentNode[IO](all.map(t => t.descriptor.kind -> t).toMap, metrics): NodeType[IO]) :: all.map(t => new StreamMember[IO](t): NodeType[IO])
      }
      result <- IOActorSystem[IO]("bodies").use(system => ActorFlowEngine.make[IO](system, journal, runnerNodes = nodes, metrics = Some(metrics)).flatMap(f))
    } yield result

  private def save(engine: FlowEngine[IO], flow: FlowDef): IO[FlowDef] =
    engine.store.save(flow).flatMap(r => IO.fromEither(r.left.map(e => new RuntimeException(e.map(_.message).mkString("; ")))))

  private val in = NodeDef("in", HttpInNode.Kind, json("""{"method":"POST","path":"upload","body":"stream"}"""), List(OutputDecl("request", path("request"), HttpInNode.RequestType)))

  private def upload(nodes: List[NodeDef], edges: List[Edge]) = FlowDef("up", "Upload", in :: nodes, edges)

  private val request = Json.obj("request" -> Json.obj("body" -> RequestBody.handle(Some("application/x-ndjson"), None)))

  /** A body that remembers whether anyone read it, as the hooks put it in the container of the run. */
  private def body(pulled: Ref[IO, Boolean], text: String): IO[ReadOnce[IO, RequestBody[IO]]] =
    ReadOnce.of[IO, RequestBody[IO]](RequestBody(Stream.eval(pulled.set(true)).drain ++ Stream.emits(text.getBytes("UTF-8").toSeq), Some("application/x-ndjson"), None), "the body")

  private def run(engine: FlowEngine[IO], flow: FlowDef, once: Option[ReadOnce[IO, RequestBody[IO]]], state: Json = request) =
    save(engine, flow).flatMap(f => engine.runEphemeral(f, "in", state, "up:1", once.toList.map(o => Key.declare(RunScope.RequestBody[IO]).pure[IO](o))))

  "every branch of the source gets each line of the body, which is read once" in {
    val flow = upload(
      List(
        NodeDef("src", BodySource.Kind, json("""{"format":"ndjson"}""")),
        NodeDef("all", CollectSink.Kind, Json.obj(), List(OutputDecl("all", path("out.all"), DataType.ListOf(DataType.AnyJson)))),
        NodeDef("ns", CollectSink.Kind, json("""{"path":"n"}"""), List(OutputDecl("ns", path("out.ns"), DataType.ListOf(DataType.AnyJson))))
      ),
      List(Edge("in", "src"), Edge("src", "all"), Edge("src", "ns"))
    )
    for {
      pulled <- Ref.of[IO, Boolean](false)
      once <- body(pulled, "{\"n\":1}\n{\"n\":2}\r\n\n{\"n\":3}")
      r <- withEngine(e => run(e, flow, Some(once)))
      again <- once.take
      read <- pulled.get
    } yield {
      r.error shouldBe None
      r.state.hcursor.downField("out").get[List[Json]]("ns") shouldBe Right(List(1, 2, 3).map(Json.fromInt))
      r.state.hcursor.downField("out").downField("all").as[List[Json]].map(_.size) shouldBe Right(3)
      read shouldBe true
      again.isLeft shouldBe true
    }
  }

  "a run that does not get to the source leaves the body unread" in {
    val flow = upload(Nil, Nil)
    for {
      pulled <- Ref.of[IO, Boolean](false)
      once <- body(pulled, "x")
      r <- withEngine(e => run(e, flow, Some(once)))
      read <- pulled.get
    } yield {
      r.error shouldBe None
      read shouldBe false
    }
  }

  "a body given as a value (a test from the editor) is read too" in {
    val flow = upload(
      List(
        NodeDef("src", BodySource.Kind, json("""{"format":"lines"}""")),
        NodeDef("all", CollectSink.Kind, Json.obj(), List(OutputDecl("all", path("out.all"), DataType.ListOf(DataType.AnyJson))))
      ),
      List(Edge("in", "src"), Edge("src", "all"))
    )
    withEngine(e => run(e, flow, None, Json.obj("request" -> Json.obj("body" -> Json.fromString("a\nb"))))).map { r =>
      r.state.hcursor.downField("out").get[List[String]]("all") shouldBe Right(List("a", "b"))
    }
  }

  "two sources of the same body, and a source that never ends, are refused" in {
    val catalog = new NodeCatalog(xplat.flow.nodes.CoreNodes.catalog.all ++ StreamNodes.catalog.all)
    val twice = upload(List(NodeDef("a", BodySource.Kind), NodeDef("b", BodySource.Kind)), List(Edge("in", "a"), Edge("in", "b")))
    val queue = upload(List(NodeDef("q", QueueSource.Kind, json("""{"connection":"k","source":"t"}"""))), List(Edge("in", "q")))
    FlowValidator.validate(twice, catalog).map(_.code) should contain("consumed-twice")
    FlowValidator.validate(queue, catalog).map(_.code) should contain("needs-durable-flow")
  }
}
