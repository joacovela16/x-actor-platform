package xplat.flow.stream

import cats.effect.{IO, Ref}
import io.circe.Json
import xplat.flow.model._

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._

class FileSourceTest extends StreamSpec {

  private def withRoot[A](f: Path => IO[A]): IO[A] =
    cats.effect.Resource.make(IO.blocking(Files.createTempDirectory("files")))(d => IO.blocking(Files.walk(d).iterator.asScala.toList.reverse.foreach(Files.delete))).use(f)

  private def read(root: Path, params: Json, state: Json = Json.obj()): IO[List[Json]] =
    for {
      metrics <- NodeMetrics.make[IO]()
      dead <- Ref.of[IO, Vector[Json]](Vector.empty)
      node = NodeDef("f", FileSource.Kind, params)
      ctx = new StreamContext[IO](node, NodeInput(params, state, instanceId = "i", nodeId = "f"), false, metrics, dead, IO.realTime.map(_.toMillis), 10)
      out <- new FileSource[IO](Some(root)).open(ctx).map(_.value).compile.toList
    } yield out

  "reads a file of the root, line by line or as JSON, at a path made from the state" in withRoot { root =>
    for {
      _ <- IO.blocking { Files.createDirectories(root.resolve("up")); Files.writeString(root.resolve("up/7.ndjson"), "{\"n\":1}\n\n{\"n\":2}\r\n") }
      asJson <- read(root, json("""{"path": "up/${state.id}.ndjson", "format": "ndjson"}"""), json("""{"id": 7}"""))
      lines <- read(root, json("""{"path": "up/7.ndjson"}"""))
    } yield {
      asJson shouldBe List(json("""{"n":1}"""), json("""{"n":2}"""))
      lines shouldBe List(Json.fromString("{\"n\":1}"), Json.fromString("{\"n\":2}"))
    }
  }

  "refuses a path out of the root, and a file that is not there" in withRoot { root =>
    for {
      out <- read(root, json("""{"path": "../etc/passwd"}""")).attempt
      missing <- read(root, json("""{"path": "nope.txt"}""")).attempt
    } yield {
      out.left.toOption.get.getMessage should include("not a path inside")
      missing.left.toOption.get.getMessage should include("there is no file")
    }
  }
}
