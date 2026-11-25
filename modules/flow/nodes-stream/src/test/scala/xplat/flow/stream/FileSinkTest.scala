package xplat.flow.stream

import cats.effect.{IO, Ref}
import fs2.Stream
import io.circe.Json
import xplat.flow.model._

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.jdk.CollectionConverters._

class FileSinkTest extends StreamSpec {

  private def withRoot[A](f: Path => IO[A]): IO[A] =
    cats.effect.Resource.make(IO.blocking(Files.createTempDirectory("files")))(d => IO.blocking(Files.walk(d).iterator.asScala.toList.reverse.foreach(Files.delete))).use(f)

  private def sink(root: Path, params: Json, state: Json, input: Stream[IO, Elem[IO]]): IO[(Map[String, Json], Vector[Json])] =
    for {
      metrics <- NodeMetrics.make[IO]()
      dead <- Ref.of[IO, Vector[Json]](Vector.empty)
      node = NodeDef("f", FileSink.Kind, params, FileSink.descriptor.defaultOutputs(params))
      ctx = new StreamContext[IO](node, NodeInput(params, state, instanceId = "i", nodeId = "f"), false, metrics, dead, IO.realTime.map(_.toMillis), 10)
      r <- new FileSink[IO](Some(root)).drain(ctx, input)
      d <- dead.get
    } yield (r, d)

  private def read(p: Path): String = new String(Files.readAllBytes(p), UTF_8)
  private def names(root: Path): List[String] = Files.walk(root).iterator.asScala.filter(Files.isRegularFile(_)).map(root.relativize(_).toString).toList.sorted

  "writes each element as a line of JSON, at a path made from the state, and says what it wrote" in withRoot { root =>
    val state = json("""{"request": {"params": {"id": "42"}}}""")
    sink(root, json("""{"path": "uploads/${state.request.params.id}.ndjson"}"""), state, plain(json("""{"n":1}"""), json("""{"n":2}"""))).map { case (r, _) =>
      read(root.resolve("uploads/42.ndjson")) shouldBe "{\"n\":1}\n{\"n\":2}\n"
      r("file") shouldBe json("""{"path": "uploads/42.ndjson", "bytes": 16, "count": 2}""")
      names(root) shouldBe List("uploads/42.ndjson")
    }
  }

  "a stream that fails leaves the old file as it was, and no temporary file" in withRoot { root =>
    val target = root.resolve("a.txt")
    val failing = plain(Json.fromString("new")) ++ Stream.raiseError[IO](new RuntimeException("cut"))
    for {
      _ <- IO.blocking(Files.writeString(target, "old\n"))
      r <- sink(root, json("""{"path": "a.txt", "format": "lines"}"""), Json.obj(), failing).attempt
    } yield {
      r.isLeft shouldBe true
      read(target) shouldBe "old\n"
      names(root) shouldBe List("a.txt")
    }
  }

  "appends, and writes base64 elements as bytes" in withRoot { root =>
    val b64 = (s: String) => Json.fromString(Base64.getEncoder.encodeToString(s.getBytes(UTF_8)))
    for {
      _ <- sink(root, json("""{"path": "log.txt", "format": "lines", "mode": "append"}"""), Json.obj(), plain(Json.fromString("a")))
      _ <- sink(root, json("""{"path": "log.txt", "format": "lines", "mode": "append"}"""), Json.obj(), plain(Json.fromString("b")))
      written <- sink(root, json("""{"path": "bin", "format": "bytes"}"""), Json.obj(), plain(b64("he"), Json.fromInt(1), b64("llo")))
    } yield {
      read(root.resolve("log.txt")) shouldBe "a\nb\n"
      read(root.resolve("bin")) shouldBe "hello"
      written._2.size shouldBe 1
    }
  }

  "a path out of the directory of files is refused" in withRoot { root =>
    List("../out.txt", "/etc/x", "a/../../b").foldLeft(IO.pure(succeed)) { (acc, p) =>
      acc >> sink(root, Json.obj("path" -> Json.fromString(p)), Json.obj(), plain(Json.fromInt(1))).attempt.map(_.isLeft shouldBe true)
    }
  }
}
