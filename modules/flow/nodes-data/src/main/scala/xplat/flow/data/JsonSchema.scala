package xplat.flow.data

import io.circe.{Json, JsonNumber}

import scala.util.Try
import scala.util.matching.Regex

/** A JSON Schema (draft 2020-12 / 07), with the keywords that validate data:
  *
  *   - `type` (one or a list), `enum`, `const`
  *   - objects: `properties`, `required`, `additionalProperties` (boolean or schema), `minProperties`, `maxProperties`
  *   - lists: `items`, `minItems`, `maxItems`, `uniqueItems`
  *   - texts: `minLength`, `maxLength`, `pattern`, `format` (`email`, `date`, `date-time`, `uuid`, `uri`)
  *   - numbers: `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`
  *   - `allOf`, `anyOf`, `oneOf`, `not`, and `$ref` to `#/$defs/<name>` or `#/definitions/<name>`
  *
  * The others (annotations such as `title`, `description`, `default`) are ignored. It answers every problem, each with the path
  * of the value (`/order/lines/0/qty`), not only the first.
  */
final class JsonSchema private (root: Json) {

  def validate(value: Json): List[JsonSchema.Problem] = check(root, value, Nil, 0)

  private def check(schema: Json, value: Json, at: List[String], depth: Int): List[JsonSchema.Problem] =
    if (depth > 64) List(JsonSchema.Problem(JsonSchema.pointer(at), "the schema refers to itself too deep"))
    else
      schema.asBoolean match {
        case Some(true)  => Nil
        case Some(false) => List(JsonSchema.Problem(JsonSchema.pointer(at), "no value is allowed here"))
        case None =>
          schema.asObject.fold(List.empty[JsonSchema.Problem]) { s =>
            def problem(message: String) = JsonSchema.Problem(JsonSchema.pointer(at), message)
            def num(k: String): Option[BigDecimal] = s(k).flatMap(_.asNumber).flatMap(_.toBigDecimal)
            def int(k: String): Option[Int] = s(k).flatMap(_.asNumber).flatMap(_.toInt)
            val sub = (sch: Json, v: Json, more: List[String]) => check(sch, v, at ++ more, depth + 1)

            val ref = s("$ref").flatMap(_.asString).toList.flatMap { r =>
              resolve(r) match {
                case Some(target) => sub(target, value, Nil)
                case None         => List(problem(s"the schema has a $$ref that it cannot follow: $r"))
              }
            }

            val types = s("type").toList.flatMap(t => t.asString.toList ++ t.asArray.toList.flatten.flatMap(_.asString))
            val typed = if (types.isEmpty || types.exists(JsonSchema.is(_, value))) Nil else List(problem(s"must be ${types.mkString(" or ")}, not ${JsonSchema.typeOf(value)}"))

            val enumerated = s("enum").flatMap(_.asArray).filterNot(_.contains(value)).map(e => problem(s"must be one of ${e.map(_.noSpaces).mkString(", ")}")).toList
            val constant = s("const").filter(_ != value).map(c => problem(s"must be ${c.noSpaces}")).toList

            val objects = value.asObject.toList.flatMap { o =>
              val props = s("properties").flatMap(_.asObject)
              val required = s("required").flatMap(_.asArray).toList.flatten.flatMap(_.asString).filterNot(o.contains).map(k => problem(s"'$k' is required"))
              val inProps = props.toList.flatMap(_.toList).flatMap { case (k, sch) => o(k).toList.flatMap(v => sub(sch, v, List(k))) }
              val extra = o.keys.filterNot(k => props.exists(_.contains(k))).toList
              val additional = s("additionalProperties") match {
                case Some(b) if b.asBoolean.contains(false) => extra.map(k => JsonSchema.Problem(JsonSchema.pointer(at :+ k), "is not allowed"))
                case Some(sch) if sch.isObject              => extra.flatMap(k => sub(sch, o(k).get, List(k)))
                case _                                      => Nil
              }
              val sizes = int("minProperties").filter(o.size < _).map(n => problem(s"must have at least $n fields")).toList ++
                int("maxProperties").filter(o.size > _).map(n => problem(s"must have at most $n fields")).toList
              required ++ inProps ++ additional ++ sizes
            }

            val arrays = value.asArray.toList.flatMap { a =>
              val items = s("items").toList.flatMap(sch => a.zipWithIndex.flatMap { case (v, i) => sub(sch, v, List(i.toString)) })
              val sizes = int("minItems").filter(a.size < _).map(n => problem(s"must have at least $n items")).toList ++
                int("maxItems").filter(a.size > _).map(n => problem(s"must have at most $n items")).toList
              val unique = if (s("uniqueItems").flatMap(_.asBoolean).contains(true) && a.distinct.size != a.size) List(problem("the items must be different")) else Nil
              items ++ sizes ++ unique
            }

            val texts = value.asString.toList.flatMap { t =>
              val length = t.codePointCount(0, t.length)
              int("minLength").filter(length < _).map(n => problem(s"must have at least $n characters")).toList ++
                int("maxLength").filter(length > _).map(n => problem(s"must have at most $n characters")).toList ++
                s("pattern").flatMap(_.asString).toList.flatMap { p =>
                  Try(new Regex(p)).toOption match {
                    case Some(r) => if (r.findFirstIn(t).isDefined) Nil else List(problem(s"must match $p"))
                    case None    => List(problem(s"the pattern $p is not a regular expression"))
                  }
                } ++
                s("format").flatMap(_.asString).flatMap(f => JsonSchema.formats.get(f).filterNot(_(t)).map(_ => problem(s"is not a valid $f"))).toList
            }

            val numbers = value.asNumber.flatMap(_.toBigDecimal).toList.flatMap { n =>
              num("minimum").filter(n < _).map(m => problem(s"must be at least $m")).toList ++
                num("maximum").filter(n > _).map(m => problem(s"must be at most $m")).toList ++
                num("exclusiveMinimum").filter(n <= _).map(m => problem(s"must be more than $m")).toList ++
                num("exclusiveMaximum").filter(n >= _).map(m => problem(s"must be less than $m")).toList ++
                num("multipleOf").filter(m => m != 0 && (n % m) != 0).map(m => problem(s"must be a multiple of $m")).toList
            }

            def list(k: String): List[Json] = s(k).flatMap(_.asArray).toList.flatten
            val all = list("allOf").flatMap(sub(_, value, Nil))
            val any = s("anyOf").filter(_ => list("anyOf").forall(sub(_, value, Nil).nonEmpty)).map(_ => problem("matches none of anyOf")).toList
            val one = s("oneOf").toList.flatMap { _ =>
              val matching = list("oneOf").count(sub(_, value, Nil).isEmpty)
              if (matching == 1) Nil else List(problem(s"must match exactly one of oneOf, matches $matching"))
            }
            val not = s("not").filter(sub(_, value, Nil).isEmpty).map(_ => problem("matches what not forbids")).toList

            ref ++ typed ++ enumerated ++ constant ++ objects ++ arrays ++ texts ++ numbers ++ all ++ any ++ one ++ not
          }
      }

  private def resolve(ref: String): Option[Json] =
    if (ref == "#") Some(root)
    else if (ref.startsWith("#/")) ref.drop(2).split('/').toList.map(_.replace("~1", "/").replace("~0", "~")).foldLeft(Option(root))((j, k) => j.flatMap(_.hcursor.downField(k).focus))
    else None
}

object JsonSchema {

  /** A value that does not follow the schema: where (a JSON pointer, empty for the whole value) and why. */
  final case class Problem(path: String, message: String) {
    def toJson: Json = Json.obj("path" -> Json.fromString(path), "message" -> Json.fromString(message))
  }

  /** The schema, if it is one: an object or a boolean. */
  def apply(schema: Json): Either[String, JsonSchema] =
    if (schema.isObject || schema.isBoolean) Right(new JsonSchema(schema)) else Left("a schema is an object (or true / false)")

  private def pointer(at: List[String]): String = at.map(s => "/" + s.replace("~", "~0").replace("/", "~1")).mkString

  private def isInteger(n: JsonNumber): Boolean = n.toBigDecimal.exists(_.isWhole)

  private def is(tpe: String, v: Json): Boolean = tpe match {
    case "string"  => v.isString
    case "number"  => v.isNumber
    case "integer" => v.asNumber.exists(isInteger)
    case "boolean" => v.isBoolean
    case "object"  => v.isObject
    case "array"   => v.isArray
    case "null"    => v.isNull
    case _         => false
  }

  private def typeOf(v: Json): String =
    v.fold("null", _ => "boolean", n => if (isInteger(n)) "integer" else "number", _ => "string", _ => "array", _ => "object")

  private val Email = "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$".r
  private val Uuid = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$".r

  private val formats: Map[String, String => Boolean] = Map(
    "email" -> (t => Email.findFirstIn(t).isDefined),
    "uuid" -> (t => Uuid.findFirstIn(t).isDefined),
    "date" -> (t => Try(java.time.LocalDate.parse(t)).isSuccess),
    "date-time" -> (t => Try(java.time.OffsetDateTime.parse(t)).isSuccess),
    "uri" -> (t => Try(new java.net.URI(t)).toOption.exists(_.isAbsolute))
  )
}
