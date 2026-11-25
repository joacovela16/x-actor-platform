package xplat.flow.data

import cats.effect.{IO, Ref}
import cats.effect.unsafe.implicits.global
import fs2.Stream
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._
import xplat.flow.stream.{Elem, NodeMetrics, StreamContext, StreamOperator}

class CsvOpsTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)

  private def through(op: StreamOperator[IO], params: String, values: Json*): (List[Json], Vector[Json]) =
    (for {
      metrics <- NodeMetrics.make[IO]()
      dead <- Ref.of[IO, Vector[Json]](Vector.empty)
      node = NodeDef("c", "x", json(params))
      ctx = new StreamContext[IO](node, NodeInput(json(params), Json.obj()), false, metrics, dead, IO.pure(0L), 10)
      out <- op(ctx, Map(Port.In -> Stream.emits(values).map(Elem.of[IO](_, 0L)).covary[IO])).map(_.value).compile.toList
      d <- dead.get
    } yield (out, d)).unsafeRunSync()

  "stream.csv.parse turns lines into objects by the header" in {
    val (out, dead) = through(new CsvParseOp[IO], "{}", Json.fromString("id,name"), Json.fromString("1,\"a, b\""), Json.fromString("2,c"), Json.fromInt(5))
    out shouldBe List(json("""{"id":"1","name":"a, b"}"""), json("""{"id":"2","name":"c"}"""))
    dead should have size 1
  }

  "stream.csv.format writes a header and a line for each object" in {
    val (out, _) = through(new CsvFormatOp[IO], "{}", json("""{"id":1,"name":"a, b"}"""), json("""{"name":"c","id":2}"""))
    out shouldBe List("id,name", "1,\"a, b\"", "2,c").map(Json.fromString)
  }
}
