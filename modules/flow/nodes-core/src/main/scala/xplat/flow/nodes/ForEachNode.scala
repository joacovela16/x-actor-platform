package xplat.flow.nodes

import io.circe.{Decoder, Json}
import xplat.flow.model._

/** What `core.foreach` is (it runs on the JVM, as [[ForEachRunner]]): it runs a flow once for each item of a list of the state. */
object ForEachNode {

  val Kind: String = "core.foreach"
  val Results: String = "results"

  final case class Params(
      flowId: String,
      items: StatePath,
      itemInput: String,
      indexInput: Option[String] = None,
      revision: Option[Int] = None,
      inputs: Map[String, StatePath] = Map.empty,
      concurrency: Int = 4,
      continueOnError: Boolean = false
  )

  object Params {
    implicit val decoder: Decoder[Params] = Decoder.instance { c =>
      for {
        flowId <- c.get[String]("flowId")
        items <- c.get[StatePath]("items")
        itemInput <- c.getOrElse[String]("itemInput")("item")
        indexInput <- c.get[Option[String]]("indexInput")
        revision <- c.get[Option[Int]]("revision")
        inputs <- c.getOrElse[Map[String, StatePath]]("inputs")(Map.empty)
        concurrency <- c.getOrElse[Int]("concurrency")(4)
        continueOnError <- c.getOrElse[Boolean]("continueOnError")(false)
      } yield Params(flowId, items, itemInput, indexInput.filter(_.nonEmpty), revision, inputs, concurrency, continueOnError)
    }
  }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Flow control",
    label = "For each",
    description = "Runs a flow for each item of a list, several at a time, and writes the outputs of each run in order.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("flowId", DataType.Str, description = Some("The flow to run for each item")),
        ConfigSchema.Field("items", DataType.Str, description = Some("Path of the list in the state, such as order.lines")),
        ConfigSchema.Field("itemInput", DataType.Str, required = false, default = Some(Json.fromString("item")), description = Some("Input of the flow that receives the item")),
        ConfigSchema.Field("indexInput", DataType.Str, required = false, description = Some("Input of the flow that receives the position, if any")),
        ConfigSchema.Field("revision", DataType.Num, required = false, description = Some("Revision of the flow; the latest if empty")),
        ConfigSchema.Field("inputs", DataType.AnyJson, required = false, default = Some(Json.obj()), description = Some("Other inputs of the flow -> path in this state, the same for every run")),
        ConfigSchema.Field("concurrency", DataType.Num, required = false, default = Some(Json.fromInt(4)), description = Some("How many runs at a time")),
        ConfigSchema.Field("continueOnError", DataType.Bool, required = false, default = Some(Json.False), description = Some("A failed run is {error} in results instead of failing the node"))
      )
    ),
    sideEffects = SideEffects.Write,
    defaultOutputs = _ => List(OutputDecl(Results, StatePath(List(Results)), DataType.ListOf(DataType.AnyJson))),
    reads = json => json.as[Params].toOption.toList.flatMap(p => StateRead(p.items, DataType.ListOf(DataType.AnyJson)) :: p.inputs.values.toList.map(StateRead(_, DataType.AnyJson))),
    checkParams = json =>
      json.as[Params] match {
        case Left(e)                      => List(e.message)
        case Right(p) if p.concurrency < 1 => List("concurrency must be at least 1")
        case Right(p) if p.inputs.contains(p.itemInput) || p.indexInput.exists(p.inputs.contains) => List("the item and index inputs cannot be in inputs too")
        case Right(_)                     => Nil
      }
  )
}
