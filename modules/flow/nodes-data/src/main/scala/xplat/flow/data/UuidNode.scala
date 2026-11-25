package xplat.flow.data

import cats.effect.Sync
import io.circe.Json
import xplat.flow.model._
import xplat.flow.nodes.NodeType

import java.util.UUID

/** A random UUID (version 4), as `uuid`. A node that reuses its last run (run policy `skip`) keeps the one it made. */
final class UuidNode[F[_]](implicit F: Sync[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = UuidNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = F.delay(NodeOutput.ok(Map(UuidNode.Uuid -> Json.fromString(UUID.randomUUID().toString))))
}

object UuidNode {

  val Kind: String = "crypto.uuid"
  val Uuid: String = "uuid"

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Crypto",
    label = "UUID",
    description = "A random UUID (version 4).",
    sideEffects = SideEffects.Pure,
    defaultOutputs = _ => List(OutputDecl(Uuid, StatePath(List("id")), DataType.Str))
  )
}
