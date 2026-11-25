package xplat.flow.data

import cats.effect.Temporal
import cats.syntax.all._
import fs2.Stream
import io.circe.Json
import xplat.flow.model._
import xplat.flow.stream.{Elem, StreamContext, StreamOperator, StreamPorts}

/** Turns lines of CSV (what `stream.source.file` or `stream.source.body` give with `lines`) into objects, by the names of the first
  * line (`header`), or into lists of texts. One record per line: a quoted field with a line break inside is not supported here
  * (use `data.parse` on the whole text). A line that is not CSV is a dead letter.
  */
final class CsvParseOp[F[_]](implicit F: Temporal[F]) extends StreamOperator[F] {

  val descriptor: NodeDescriptor = CsvParseOp.descriptor

  def apply(ctx: StreamContext[F], inputs: Map[String, Stream[F, Elem[F]]]): Stream[F, Elem[F]] =
    Formats.options(ctx.params) match {
      case Left(problem) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case Right(o) =>
        inputs.getOrElse(Port.In, Stream.empty).evalMapAccumulate(Option.empty[List[String]]) { (names, e) =>
          val fields = e.value.asString.toRight("the element is not a line of text").flatMap(Csv.rows(_, o.delimiter)).map(_.headOption.getOrElse(Nil))
          (fields, names) match {
            case (Left(error), _) => ctx.fail(e, error).as(names -> Option.empty[Elem[F]])
            case (Right(row), None) if o.header => ctx.drop(e).as((Option(row), Option.empty[Elem[F]]))
            case (Right(row), Some(header)) =>
              val obj = Json.fromFields(header.zipAll(row, "", "").filter(_._1.nonEmpty).map { case (n, v) => n -> Json.fromString(v) })
              F.pure(names -> Option(ctx.element(e, obj)))
            case (Right(row), None) => F.pure(names -> Option(ctx.element(e, Json.fromValues(row.map(Json.fromString)))))
          }
        }.collect { case (_, Some(e)) => e }
    }
}

object CsvParseOp {
  val Kind: String = "stream.csv.parse"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.OperatorCategory,
    label = "CSV parse",
    description = "Turns each line of CSV into an object, by the names of the first line (or a list of texts without a header).",
    config = ConfigSchema(Formats.fields.filter(f => f.name == "delimiter" || f.name == "header")),
    ports = _ => StreamPorts.output(),
    inputs = _ => StreamPorts.input,
    checkParams = p => Formats.options(p).left.toOption.toList
  )
}
