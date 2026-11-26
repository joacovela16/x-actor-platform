package xplat.flow.data

import xplat.di.Container

import cats.effect.Async
import xplat.flow.model.NodeCatalog
import xplat.flow.nodes.{Connections, NodeType}
import xplat.flow.plugin.FlowPlugin
import xplat.flow.stream.{StreamNodeType, StreamPlugin}

/** The nodes of data (validating, parsing and formatting) and of crypto. */
object DataNodes {

  val catalog: NodeCatalog = new NodeCatalog(
    List(ValidateNode.descriptor, ParseNode.descriptor, FormatNode.descriptor, HashNode.descriptor, HmacNode.descriptor, UuidNode.descriptor, CipherNode.encrypt, CipherNode.decrypt)
  )

  def nodes[F[_]: Async]: List[NodeType[F]] = List(new ValidateNode[F], new ParseNode[F], new FormatNode[F])

  def crypto[F[_]: Async](connections: Connections[F]): List[NodeType[F]] =
    List(
      new HashNode[F],
      new HmacNode[F](connections),
      new UuidNode[F],
      new CipherNode[F](connections, encrypting = true),
      new CipherNode[F](connections, encrypting = false)
    )

  /** The CSV operators, for the plugin `stream`. */
  val streamExtra: StreamPlugin.Extra = new StreamPlugin.Extra {
    def apply[F[_]: Async](services: Container[F]): List[StreamNodeType[F]] = List(new CsvParseOp[F], new CsvFormatOp[F])
  }
}
