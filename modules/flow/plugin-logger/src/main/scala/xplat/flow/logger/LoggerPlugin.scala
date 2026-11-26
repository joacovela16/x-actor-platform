package xplat.flow.logger

import xplat.di.Container

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import io.circe.Json
import org.slf4j.{Logger, LoggerFactory}
import xplat.flow.model._
import xplat.flow.nodes.NodeType
import xplat.flow.plugin.FlowPlugin

/** The logger plugin: a `log` node that writes a message to the server's log. Installed as `logger`, its node is
  * `logger.log@1`.
  */
final class LoggerPlugin extends FlowPlugin {

  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(List(new LoggerPlugin.Log[F])))
}

object LoggerPlugin {

  val Levels: List[String] = List("trace", "debug", "info", "warn", "error")

  /** Writes `message` (its references already resolved) at `level` to the logger named `logger` (`flow.logger` by default),
    * with the instance and the node. When `includeState` is on, the state of the instance goes after the message. The
    * instance goes on through `out` unchanged.
    */
  final class Log[F[_]: Async] extends NodeType[F] {

    val descriptor: NodeDescriptor = NodeDescriptor(
      kind = "log",
      category = "Logger",
      label = "Log",
      description = "Writes a message to the server's log.",
      sideEffects = SideEffects.Write,
      config = ConfigSchema(
        List(
          ConfigSchema.Field("message", DataType.Str, description = Some("What to write; it may use ${state.…}")),
          ConfigSchema.Field("level", DataType.Str, required = false, default = Some(Json.fromString("info")), oneOf = Levels.map(Json.fromString), description = Some("Log level")),
          ConfigSchema.Field("logger", DataType.Str, required = false, default = Some(Json.fromString("flow.logger")), description = Some("Logger name")),
          ConfigSchema.Field("includeState", DataType.Bool, required = false, default = Some(Json.False), description = Some("Also write the state of the instance"))
        )
      ),
      checkParams = params =>
        params.hcursor.get[String]("level").toOption.filterNot(Levels.contains).map(l => s"level must be one of ${Levels.mkString(", ")}, not '$l'").toList
    )

    def run(input: NodeInput): F[NodeOutput] = {
      val c = input.params.hcursor
      val message = c.get[String]("message").getOrElse("")
      val level = c.get[String]("level").getOrElse("info")
      val name = c.get[String]("logger").toOption.filter(_.nonEmpty).getOrElse("flow.logger")
      val withState = c.get[Boolean]("includeState").getOrElse(false)
      if (!Levels.contains(level)) NodeOutput.failed(s"unknown level '$level'").pure[F]
      else
        Async[F].delay {
          val line = s"[${input.instanceId}/${input.nodeId}] $message" + (if (withState) s" state=${input.state.noSpaces}" else "")
          write(LoggerFactory.getLogger(name), level, line)
          NodeOutput.ok(Map.empty)
        }
    }
  }

  private def write(logger: Logger, level: String, line: String): Unit = level match {
    case "trace" => logger.trace(line)
    case "debug" => logger.debug(line)
    case "warn"  => logger.warn(line)
    case "error" => logger.error(line)
    case _       => logger.info(line)
  }
}
