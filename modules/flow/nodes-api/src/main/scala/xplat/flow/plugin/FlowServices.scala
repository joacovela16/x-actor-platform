package xplat.flow.plugin

import cats.effect.kernel.{Async, Resource, Sync}
import cats.syntax.flatMap._
import io.circe.Json
import xplat.di.{Container, Key}
import xplat.flow.engine.SegmentMetrics
import xplat.flow.entity.EntityCatalog
import xplat.flow.nodes.{ClientPool, Connections, FlowRunner, StateStore, Traces}

/** What the server publishes for plugins in its container, read by name: `import FlowServices._` and then
  * `services.connections`, `services.clients`... Each one is looked up under its key of [[FlowKeys]] when it is used, so a
  * plugin can take it when it is installed even if the plugin that publishes it comes later; it only has to use it once the server
  * runs (a node that runs), never in the factory of a service.
  */
object FlowServices {

  implicit final class Ops[F[_]](private val services: Container[F]) extends AnyVal {

    private def get[T](k: Key.Single[T]): F[T] = services.get(k)

    def connections(implicit F: Sync[F]): Connections[F] = (name: String) => get(FlowKeys.Connections[F]).flatMap(_.resolve(name))

    def clients(implicit F: Sync[F]): ClientPool[F] = new ClientPool[F] {
      def use[C, A](kind: ClientPool.Kind[F, C], connection: Connections.Resolved, extra: String)(f: C => F[A]): F[A] =
        get(FlowKeys.Clients[F]).flatMap(_.use(kind, connection, extra)(f))
      def retire(connection: String): F[Unit] = get(FlowKeys.Clients[F]).flatMap(_.retire(connection))
      override def close(connection: String): F[Unit] = get(FlowKeys.Clients[F]).flatMap(_.close(connection))
      def clients: F[List[ClientPool.Client]] = get(FlowKeys.Clients[F]).flatMap(_.clients)
    }

    def runner(implicit F: Sync[F]): FlowRunner[F] = FlowRunner.later(get(FlowKeys.Runner[F]))

    def metrics(implicit F: Sync[F]): SegmentMetrics[F] = new SegmentMetrics[F] {
      def report(instanceId: String, nodeId: String, snapshot: Json): F[Unit] = get(FlowKeys.Metrics[F]).flatMap(_.report(instanceId, nodeId, snapshot))
      def snapshot(instanceId: String): F[Map[String, Json]] = get(FlowKeys.Metrics[F]).flatMap(_.snapshot(instanceId))
      def clear(instanceId: String, nodeId: String): F[Unit] = get(FlowKeys.Metrics[F]).flatMap(_.clear(instanceId, nodeId))
    }

    def entities(implicit F: Sync[F]): F[EntityCatalog] = get(FlowKeys.Entities[F]).flatten

    def traces(implicit F: Sync[F]): Traces[F] = (instanceId: String, nodeId: String) => get(FlowKeys.Traces[F]).flatMap(_.traceparent(instanceId, nodeId))

    def state(implicit F: Sync[F]): StateStore[F] = new StateStore[F] {
      def get(key: String): F[Option[Json]] = services.get(FlowKeys.State[F]).flatMap(_.get(key))
      def put(key: String, value: Json): F[Unit] = services.get(FlowKeys.State[F]).flatMap(_.put(key, value))
      def delete(key: String): F[Unit] = services.get(FlowKeys.State[F]).flatMap(_.delete(key))
    }
  }

  /** A container with only connections and clients: no flows to run, metrics that go nowhere, no entities, no state. For tests
    * and tools.
    */
  def basic[F[_]: Async](connections: Connections[F], clients: ClientPool[F]): Resource[F, Container[F]] =
    Container[F].evalTap { c =>
      import xplat.di.Key.declare
      c.provide(
        FlowKeys.Connections[F].pure[F](connections),
        FlowKeys.Clients[F].pure[F](clients),
        FlowKeys.Runner[F].pure[F](FlowRunner.none[F]),
        FlowKeys.Metrics[F].pure[F](SegmentMetrics.none[F]),
        FlowKeys.Entities[F].pure[F](Async[F].pure(EntityCatalog.empty)),
        FlowKeys.Traces[F].pure[F](Traces.none[F]),
        FlowKeys.State[F].pure[F](StateStore.none[F])
      )
    }
}
