package xplat.flow.data

import io.circe.Json

/** The formats of `data.parse` and `data.format`. */
object Formats {

  val all: List[String] = List("json", "csv", "xml", "yaml")

  final case class Options(delimiter: Char = ',', header: Boolean = true, pretty: Boolean = false)

  def options(json: Json): Either[String, Options] = {
    val c = json.hcursor
    for {
      d <- c.getOrElse[String]("delimiter")(",").left.map(_.message)
      delimiter <- (if (d == "\\t" || d == "tab") Right('\t') else if (d.length == 1) Right(d.head) else Left(s"the delimiter must be one character, not '$d'"))
      header <- c.getOrElse[Boolean]("header")(true).left.map(_.message)
      pretty <- c.getOrElse[Boolean]("pretty")(false).left.map(_.message)
    } yield Options(delimiter, header, pretty)
  }

  def format(json: Json): Either[String, String] =
    json.hcursor.getOrElse[String]("format")("json").left.map(_.message).filterOrElse(all.contains, s"the format must be one of ${all.mkString(", ")}")

  def parse(format: String, text: String, o: Options): Either[String, Json] = format match {
    case "csv"  => Csv.parse(text, o.delimiter, o.header)
    case "xml"  => Xml.parse(text)
    case "yaml" => Yaml.parse(text)
    case _      => io.circe.parser.parse(text).left.map(e => s"the text is not JSON: ${e.message}")
  }

  def write(format: String, value: Json, o: Options): Either[String, String] = format match {
    case "csv"  => Csv.format(value, o.delimiter)
    case "xml"  => Xml.format(value, o.pretty)
    case "yaml" => Right(Yaml.format(value))
    case _      => Right(if (o.pretty) value.spaces2 else value.noSpaces)
  }

  val fields: List[xplat.flow.model.ConfigSchema.Field] = {
    import xplat.flow.model.{ConfigSchema, DataType}
    List(
      ConfigSchema.Field("format", DataType.Str, required = false, default = Some(Json.fromString("json")), oneOf = all.map(Json.fromString)),
      ConfigSchema.Field("delimiter", DataType.Str, required = false, default = Some(Json.fromString(",")), description = Some("CSV: the delimiter, one character (tab for a tab)")),
      ConfigSchema.Field("header", DataType.Bool, required = false, default = Some(Json.True), description = Some("CSV: the first row has the names of the fields")),
      ConfigSchema.Field("pretty", DataType.Bool, required = false, default = Some(Json.False), description = Some("JSON and XML: indented"))
    )
  }
}
