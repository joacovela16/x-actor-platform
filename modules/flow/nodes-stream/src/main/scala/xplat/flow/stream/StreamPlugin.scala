package xplat.flow.stream

import cats.effect.kernel.{Async, Resource}
import xplat.flow.plugin.FlowPlugin
import xplat.flow.queue.{ConsumerFactory, PublisherFactory, PublisherPool}

/** The built-in plugin `stream`: `stream.segment` and the nodes that can be in a segment. It reads and publishes to the brokers
  * with publishers of its own (on the clients of the server), runs flows with the runner of the context and reports how segments
  * go to its metrics. Its dead letters are served by routes it installs in the container.
  *
  * @param files
  *   the directory under which `stream.sink.file` writes; none, it fails.
  * @param extra
  *   kinds of stream node made elsewhere that segments can contain too (`stream.script`).
  */
final class StreamPlugin(extra: StreamPlugin.Extra = StreamPlugin.Extra.none, settings: SegmentNode.Settings = SegmentNode.Settings(), files: Option[java.nio.file.Path] = None) extends FlowPlugin {
  override def install[F[_]: Async](context: FlowPlugin.Context[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(
      FlowPlugin.Installed(
        StreamNodes.nodes[F](
          context.connections,
          ConsumerFactory.connectors[F],
          PublisherPool.on[F](context.clients, PublisherFactory.connectors[F]),
          context.metrics,
          context.runner,
          settings,
          extra[F](context),
          Some(context.traces),
          Some(context.state),
          files
        ),
        // The dead letters of the segments, and publishing them again to the queue they came from: routes of the API.
        services = context.services.toList.map { _ =>
          import xplat.di.Key.declare
          xplat.flow.http.HttpEndpoints.Routes[F]
            .dependsOn(xplat.flow.engine.EngineKeys.Engine[F])
            .pure[F](e => DeadLetterRoutes[F](e, context.connections, PublisherPool.on[F](context.clients, PublisherFactory.connectors[F])))
        }
      )
    )
}

object StreamPlugin {
  val Name: String = "stream"

  /** Kinds of stream node for any effect, made with what the server gives plugins (connections, clients...). */
  trait Extra {
    def apply[F[_]: Async](context: FlowPlugin.Context[F]): List[StreamNodeType[F]]
  }

  object Extra {
    val none: Extra = new Extra {
      def apply[F[_]: Async](context: FlowPlugin.Context[F]): List[StreamNodeType[F]] = Nil
    }

    /** The kinds of all of them. */
    def all(extras: Extra*): Extra = new Extra {
      def apply[F[_]: Async](context: FlowPlugin.Context[F]): List[StreamNodeType[F]] = extras.toList.flatMap(_.apply[F](context))
    }
  }
}
