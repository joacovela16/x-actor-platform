package xplat.flow.logger

import cats.effect.{IO, Resource}
import io.circe.Json
import xplat.flow.model.NodeInput
import xplat.flow.plugin.testkit.{PluginContract, PluginHarness}

import java.nio.file.{Path, Paths}
import scala.io.Source

/** The logger passes the contract, loaded from its jar as the server would. */
class LoggerContract extends PluginContract {

  private def path(resource: String): Path = {
    val s = Source.fromResource(resource)
    try Paths.get(s.mkString.trim)
    finally s.close()
  }

  def plugin: Resource[IO, PluginHarness] = PluginHarness.jvm(path("plugin.jar.path"), path("plugin.manifest.path"))

  override def samples: Map[String, List[NodeInput]] = Map(
    "log" -> List(
      NodeInput(Json.obj("message" -> Json.fromString("hola ${state.who}"), "level" -> Json.fromString("warn")), Json.obj("who" -> Json.fromString("ana"))),
      NodeInput(Json.obj("message" -> Json.fromString("todo"), "includeState" -> Json.True), Json.obj("n" -> Json.fromInt(1)))
    )
  )
}
