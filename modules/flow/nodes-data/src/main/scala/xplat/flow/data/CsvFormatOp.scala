package xplat.flow.data

import cats.effect.Temporal
import fs2.Stream
import io.circe.Json
import xplat.flow.model._
import xplat.flow.stream.{Elem, StreamContext, StreamOperator, StreamPorts}

/** Turns objects into lines of CSV, the fields in the order of `columns` (or of the first element), with a first line of names
  * if `header`: to write a CSV file with `stream.sink.file` and `lines`. A list is written as it is.
  */
final class CsvFormatOp[F[_]](implicit F: Temporal[F]) extends StreamOperator[F] {

  val descriptor: NodeDescriptor = CsvFormatOp.descriptor

  def apply(ctx: StreamContext[F], inputs: Map[String, Stream[F, Elem[F]]]): Stream[F, Elem[F]] =
    (Formats.options(ctx.params), ctx.params.hcursor.getOrElse[List[String]]("columns")(Nil).left.map(_.message)) match {
      case (Left(problem), _) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case (_, Left(problem)) => Stream.raiseError[F](new IllegalArgumentException(problem))
      case (Right(o), Right(given)) =>
        def line(fields: Seq[String]) = Json.fromString(fields.map(Csv.quote(_, o.delimiter)).mkString(o.delimiter.toString))
        inputs.getOrElse(Port.In, Stream.empty).mapAccumulate(Option(given).filter(_.nonEmpty)) { (columns, e) =>
          e.value.asObject match {
            case Some(obj) =>
              val cols = columns.getOrElse(obj.keys.toList)
              val row = ctx.element(e, line(cols.map(c => obj(c).fold("")(Csv.field))))
              val first = if (columns.isEmpty && o.header) List(ctx.element(e, line(cols)).copy(ack = F.unit)) else Nil
              (Some(cols), first :+ row)
            case None => (columns, List(ctx.element(e, line(e.value.asArray.getOrElse(Vector(e.value)).map(Csv.field)))))
          }
        }.flatMap { case (_, es) => Stream.emits(es) }
    }
}

object CsvFormatOp {
  val Kind: String = "stream.csv.format"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = StreamPorts.OperatorCategory,
    label = "CSV format",
    description = "Turns each object into a line of CSV, with a first line of names; for writing a CSV file.",
    config = ConfigSchema(
      ConfigSchema.Field("columns", DataType.ListOf(DataType.Str), required = false, default = Some(Json.arr()), description = Some("The fields, in order; those of the first element if empty")) ::
        Formats.fields.filter(f => f.name == "delimiter" || f.name == "header")
    ),
    ports = _ => StreamPorts.output(),
    inputs = _ => StreamPorts.input,
    checkParams = p => Formats.options(p).left.toOption.toList
  )
}
