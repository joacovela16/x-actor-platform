package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.{Decoder, Json}
import xplat.flow.model._

/** Waits and then goes on through `out`: for a time (`duration`, such as `2d`) or until a moment (`until`, a reference to a
  * value of the state, milliseconds since the epoch or an ISO-8601 text). The wait is recorded, so it survives a restart, and a
  * moment that has passed makes no wait.
  */
final class WaitNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = WaitNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = WaitNode.evaluate(input).pure[F]
}

object WaitNode {

  val Kind: String = "core.wait"

  final case class Params(duration: Option[String] = None, until: Option[String] = None)

  object Params {
    implicit val decoder: Decoder[Params] = Decoder.instance { c =>
      for {
        duration <- c.get[Option[String]]("duration")
        until <- c.get[Option[String]]("until")
      } yield Params(duration.filter(_.trim.nonEmpty), until.filter(_.trim.nonEmpty))
    }
  }

  def params(json: Json): Either[String, Params] =
    json.as[Params].left.map(e => s"invalid configuration: ${e.message}").flatMap {
      case Params(None, None)       => Left("give a duration or an until")
      case Params(Some(_), Some(_)) => Left("give a duration or an until, not both")
      case p                        => Right(p)
    }

  /** A moment: milliseconds since the epoch, or an ISO-8601 text (`2026-11-20T10:00:00Z`, with an offset). */
  def moment(value: Json): Either[String, Long] =
    value.asNumber.flatMap(_.toLong).map(Right(_)).orElse(value.asString.map { t =>
      iso(t).toRight(s"'$t' is not an ISO-8601 time, such as 2026-11-20T10:00:00Z")
    }).getOrElse(Left(s"${value.noSpaces} is not a time"))

  private val Iso = """^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(Z|[+-]\d{2}:?\d{2})?$""".r

  /** `2026-11-20`, `2026-11-20T10:00Z`, `2026-11-20T10:00:00.5+01:00`, in milliseconds since the epoch (UTC without an offset). It
    * does not use `java.time`, so it works in the browser too.
    */
  def iso(text: String): Option[Long] =
    text.trim match {
      case Iso(y, mo, d, h, mi, s, frac, zone) =>
        val (year, month, day) = (y.toInt, mo.toInt, d.toInt)
        val (hour, minute, second) = (Option(h).fold(0)(_.toInt), Option(mi).fold(0)(_.toInt), Option(s).fold(0)(_.toInt))
        val millis = Option(frac).fold(0)(f => (f + "00").take(3).toInt)
        val offset = Option(zone).filter(_ != "Z").fold(0) { z =>
          val digits = z.drop(1).filter(_.isDigit)
          (if (z.head == '-') -1 else 1) * (digits.take(2).toInt * 60 + digits.drop(2).toInt)
        }
        val leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
        val days = List(31, if (leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
        if (month < 1 || month > 12 || day < 1 || day > days(month - 1) || hour > 23 || minute > 59 || second > 59) None
        else Some((epochDay(year, month, day) * 86400L + hour * 3600L + minute * 60L + second - offset * 60L) * 1000L + millis)
      case _ => None
    }

  /** Days from 1970-01-01 to the date (the civil-from-days algorithm of H. Hinnant). */
  private def epochDay(year: Int, month: Int, day: Int): Long = {
    val y = if (month <= 2) year - 1 else year
    val era = (if (y >= 0) y else y - 399) / 400
    val yoe = y - era * 400
    val doy = (153 * (if (month > 2) month - 3 else month + 9) + 2) / 5 + day - 1
    val doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
    era * 146097L + doe - 719468L
  }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    durability = Durability.Durable,
    category = "Flow control",
    label = "Wait",
    description = "Waits for a time (such as 2h) or until a moment of the state, and then goes on. The wait survives a restart.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("duration", DataType.Str, required = false, description = Some("How long: a number and s, m, h or d, such as 30m")),
        ConfigSchema.Field("until", DataType.Str, required = false, description = Some("Until when: a reference such as ${state.order.dueAt} (milliseconds or ISO-8601)"))
      )
    ),
    sideEffects = SideEffects.Pure,
    reads = json => params(json).toOption.flatMap(_.until).toList.flatMap(Template.textReads).map(StateRead(_, DataType.AnyJson)),
    checkParams = json =>
      params(json) match {
        case Left(problem) => List(problem)
        case Right(p) =>
          p.duration.flatMap(d => CronNode.duration(d).left.toOption).map(e => s"duration: $e").toList ++
            p.until.toList.flatMap(Template.textProblems).map(e => s"until: $e")
      }
  )

  def evaluate(input: NodeInput): NodeOutput =
    params(input.params).flatMap {
      case Params(Some(d), _) => CronNode.duration(d).map(input.now + _)
      case Params(_, Some(u)) => Template.resolve(Json.fromString(u), input).flatMap(moment)
      case _                  => Left("give a duration or an until")
    } match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(at)     => NodeOutput.waitUntil(at, Map("until" -> Json.fromLong(at)))
    }
}
