package xplat.flow.model

import io.circe.{Decoder, Encoder}

/** The specification of a flow: a graph of nodes without cycles. It is plain data, stored and exchanged as JSON.
  *
  * @param version
  *   the version of the format, so flows that were saved can be migrated.
  * @param inputs
  *   the values in the global state when the execution starts. A trigger provides them, or the flow that calls this one.
  * @param outputs
  *   the values of its state that it exposes to the flows that call it, with their types. `target` is where they are in
  *   its own state.
  * @param revision
  *   the revision of the content, which grows with every change that is saved. Flows that call this one can name one.
  * @param layout
  *   where the editor draws each node, by node id. Optional, and ignored by everything but the editor.
  * @param mode
  *   durable (an instance in the journal) or ephemeral (in memory while a request is answered). See [[FlowMode]].
  * @param transient
  *   values that a durable flow receives from whoever calls it in memory only, never in the journal or the audit: a token, for
  *   instance. Each one is at `transient.<name>` in the state its nodes see. After a restart they are gone, so a node that needs one
  *   then fails: what a flow needs to go on after a restart goes in `inputs`.
  */
final case class FlowDef(
    id: String,
    name: String,
    nodes: List[NodeDef],
    edges: List[Edge] = Nil,
    inputs: List[OutputDecl] = Nil,
    outputs: List[OutputDecl] = Nil,
    revision: Int = 1,
    version: Int = FlowDef.CurrentVersion,
    layout: Map[String, Position] = Map.empty,
    tests: List[FlowTest] = Nil,
    mode: FlowMode = FlowMode.Durable,
    transient: List[OutputDecl] = Nil
) {

  def ephemeral: Boolean = mode == FlowMode.Ephemeral
}

object FlowDef {

  val CurrentVersion: Int = 1

  private val core: Encoder.AsObject[FlowDef] =
    Encoder.forProduct8("version", "id", "name", "revision", "inputs", "outputs", "nodes", "edges")((f: FlowDef) =>
      (f.version, f.id, f.name, f.revision, f.inputs, f.outputs, f.nodes, f.edges)
    )

  /** Where the transient values are in the state that the nodes see. */
  val TransientRoot: String = "transient"

  /** The layout, the tests, the mode and the transient values are written only when they are not the default. */
  implicit val encoder: Encoder[FlowDef] = Encoder.instance { f =>
    val json = core(f)
    val withMode = if (f.mode == FlowMode.Durable) json else json.mapObject(_.add("mode", Encoder[FlowMode].apply(f.mode)))
    val withTransient = if (f.transient.isEmpty) withMode else withMode.mapObject(_.add("transient", Encoder[List[OutputDecl]].apply(f.transient)))
    val withLayout = if (f.layout.isEmpty) withTransient else withTransient.mapObject(_.add("layout", Encoder[Map[String, Position]].apply(f.layout)))
    if (f.tests.isEmpty) withLayout else withLayout.mapObject(_.add("tests", Encoder[List[FlowTest]].apply(f.tests)))
  }

  implicit val decoder: Decoder[FlowDef] = Decoder.instance { c =>
    for {
      version <- c.getOrElse[Int]("version")(CurrentVersion)
      id <- c.get[String]("id")
      name <- c.get[String]("name")
      revision <- c.getOrElse[Int]("revision")(1)
      inputs <- c.getOrElse[List[OutputDecl]]("inputs")(Nil)
      outputs <- c.getOrElse[List[OutputDecl]]("outputs")(Nil)
      nodes <- c.get[List[NodeDef]]("nodes")
      edges <- c.getOrElse[List[Edge]]("edges")(Nil)
      layout <- c.getOrElse[Map[String, Position]]("layout")(Map.empty)
      tests <- c.getOrElse[List[FlowTest]]("tests")(Nil)
      mode <- c.getOrElse[FlowMode]("mode")(FlowMode.Durable)
      transient <- c.getOrElse[List[OutputDecl]]("transient")(Nil)
    } yield FlowDef(id, name, nodes, edges, inputs, outputs, revision, version, layout, tests, mode, transient)
  }
}
