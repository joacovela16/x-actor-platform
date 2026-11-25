package xplat.flow.data

import io.circe.Json
import org.yaml.snakeyaml.{DumperOptions, LoaderOptions, Yaml => Snake}
import org.yaml.snakeyaml.constructor.SafeConstructor

import scala.jdk.CollectionConverters._
import scala.util.Try

/** YAML, with SnakeYAML's safe loader (no classes are built from tags). A text with several documents gives the first. */
object Yaml {

  private def loader: Snake = {
    val options = new LoaderOptions
    options.setAllowDuplicateKeys(false)
    options.setMaxAliasesForCollections(50)
    new Snake(new SafeConstructor(options))
  }

  def parse(text: String): Either[String, Json] =
    Try(toJson(loader.load[AnyRef](text))).toEither.left.map(e => s"the text is not YAML: ${e.getMessage}")

  private def toJson(v: Any): Json = v match {
    case null                       => Json.Null
    case b: java.lang.Boolean       => Json.fromBoolean(b)
    case i: java.lang.Integer       => Json.fromInt(i)
    case l: java.lang.Long          => Json.fromLong(l)
    case b: java.math.BigInteger    => Json.fromBigInt(BigInt(b))
    case d: java.lang.Double        => Json.fromDoubleOrString(d)
    case s: String                  => Json.fromString(s)
    case d: java.util.Date          => Json.fromString(d.toInstant.toString)
    case m: java.util.Map[_, _]     => Json.fromFields(m.asScala.toList.map { case (k, x) => String.valueOf(k) -> toJson(x) })
    case l: java.util.List[_]       => Json.fromValues(l.asScala.map(toJson))
    case b: Array[Byte]             => Json.fromString(java.util.Base64.getEncoder.encodeToString(b))
    case other                      => Json.fromString(other.toString)
  }

  def format(value: Json): String = {
    val options = new DumperOptions
    options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK)
    options.setPrettyFlow(true)
    new Snake(options).dump(toJava(value))
  }

  private def toJava(j: Json): AnyRef =
    j.fold[AnyRef](
      null,
      b => java.lang.Boolean.valueOf(b),
      n => n.toLong.map(java.lang.Long.valueOf).getOrElse(java.lang.Double.valueOf(n.toDouble)),
      s => s,
      a => a.map(toJava).asJava,
      o => { val m = new java.util.LinkedHashMap[String, AnyRef]; o.toList.foreach { case (k, v) => m.put(k, toJava(v)) }; m }
    )
}
