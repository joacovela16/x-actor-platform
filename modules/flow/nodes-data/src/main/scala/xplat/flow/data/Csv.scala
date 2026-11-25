package xplat.flow.data

import io.circe.Json

/** CSV as RFC 4180 says: fields between quotes may have the delimiter, quotes (doubled) and line breaks. */
object Csv {

  /** The rows of the text, each a list of fields. */
  def rows(text: String, delimiter: Char = ','): Either[String, List[List[String]]] = {
    val rows = List.newBuilder[List[String]]
    var row = List.newBuilder[String]
    val field = new StringBuilder
    var quoted = false
    var started = false // the row has something, so an empty line is not a row
    var i = 0
    var problem: Option[String] = None
    def endField(): Unit = { row += field.toString; field.clear(); started = true }
    def endRow(): Unit = { if (started || field.nonEmpty) { endField(); rows += row.result() }; row = List.newBuilder; started = false }
    while (i < text.length && problem.isEmpty) {
      val c = text.charAt(i)
      if (quoted) {
        if (c == '"') {
          if (i + 1 < text.length && text.charAt(i + 1) == '"') { field += '"'; i += 1 }
          else quoted = false
        } else field += c
      } else if (c == '"' && field.isEmpty) { quoted = true; started = true }
      else if (c == delimiter) endField()
      else if (c == '\n') endRow()
      else if (c == '\r') ()
      else field += c
      i += 1
    }
    if (quoted) problem = Some("a quoted field is not closed")
    endRow()
    problem.toLeft(rows.result())
  }

  /** The rows as objects by the names of the first row (`header`), or as lists of texts. */
  def parse(text: String, delimiter: Char = ',', header: Boolean = true): Either[String, Json] =
    rows(text, delimiter).map { rs =>
      if (!header) Json.fromValues(rs.map(r => Json.fromValues(r.map(Json.fromString))))
      else
        rs match {
          case Nil => Json.arr()
          case names :: data =>
            Json.fromValues(data.map(r => Json.fromFields(names.zipAll(r, "", "").filter(_._1.nonEmpty).map { case (n, v) => n -> Json.fromString(v) })))
        }
    }

  def field(value: Json): String = value.fold("", _.toString, _.toString, identity, _ => value.noSpaces, _ => value.noSpaces)

  def quote(text: String, delimiter: Char): String =
    if (text.exists(c => c == delimiter || c == '"' || c == '\n' || c == '\r')) "\"" + text.replace("\"", "\"\"") + "\"" else text

  /** A list of objects as CSV, with a header of the fields in order of appearance; or a list of lists, without a header. */
  def format(value: Json, delimiter: Char = ','): Either[String, String] =
    value.asArray.toRight("only a list can be CSV").flatMap { items =>
      def line(fields: Seq[String]) = fields.map(quote(_, delimiter)).mkString(delimiter.toString)
      if (items.forall(_.isArray)) Right(items.map(r => line(r.asArray.get.map(field))).map(_ + "\n").mkString)
      else if (items.forall(_.isObject)) {
        val names = items.flatMap(_.asObject.get.keys).distinct
        Right((line(names) +: items.map(o => line(names.map(n => o.asObject.get(n).fold("")(field))))).map(_ + "\n").mkString)
      } else Left("the items must be all objects or all lists")
    }
}
