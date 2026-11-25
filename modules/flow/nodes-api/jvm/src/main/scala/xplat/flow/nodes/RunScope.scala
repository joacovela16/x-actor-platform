package xplat.flow.nodes

import cats.effect.kernel.{Async, Resource}
import cats.syntax.flatMap._
import cats.syntax.functor._
import xplat.di.{Container, Key, Service}
import xplat.flow.model.FlowMode

/** The container of a run of a flow: a scope of the server's container ([[xplat.di.Container.scope]]) that lives while the run
  * does, durable or ephemeral alike. What the server's container has is seen in it; what the run registers stays in it and is
  * released when the run ends.
  *
  * The engine registers in it [[RunScope.Run]], what the run is, and [[RunScope.Vars]], variables the nodes of the run share. A
  * request served by an ephemeral flow adds its body ([[RunScope.RequestBody]]). The nodes that want it ([[ScopedNodeType]])
  * read those, and may register services of their own, under their own keys, for the nodes after them.
  *
  * It is memory: what is in it is not in the journal. A durable instance that goes on after a restart gets a new one, with the
  * run and empty variables; what has to outlive a restart goes in the state.
  */
object RunScope {

  /** What the run is.
    *
    * @param runId
    *   the id of the instance, or of the ephemeral run.
    */
  final case class RunInfo(flowId: String, revision: Int, runId: String, mode: FlowMode)

  val Run: Key.Single[RunInfo] = Key.single[RunInfo]("flow.run")

  def Vars[F[_]]: Key.Single[RunVars[F]] = Key.single[RunVars[F]]("flow.run.vars")

  /** The body of the request, unread, when its `core.http-in` node says `body: stream`. */
  def RequestBody[F[_]]: Key.Single[ReadOnce[F, RequestBody[F]]] = Key.single[ReadOnce[F, RequestBody[F]]]("flow.run.request-body")

  /** A scope of `parent` for a run, with what every run has and `extra` (what this one brings, such as a request body). */
  def open[F[_]](parent: Container[F], info: RunInfo, extra: List[Service[F]] = Nil)(implicit F: Async[F]): Resource[F, Container[F]] =
    parent.scope.evalTap { c =>
      RunVars.make[F].flatMap { vars =>
        val own = List(Key.declare(Run).pure[F](info), Key.declare(Vars[F]).pure[F](vars))
        c.provide(own ++ extra: _*).void
      }
    }

  /** A run without a server's container (a test, a tool): a container of its own. */
  def standalone[F[_]](info: RunInfo, extra: List[Service[F]] = Nil)(implicit F: Async[F]): Resource[F, Container[F]] =
    Container[F].flatMap(open(_, info, extra))

  /** The value of `key`, or why there is none: it is not registered in this run. */
  def find[F[_], T](scope: Container[F], key: Key.Single[T])(implicit F: Async[F]): F[Either[String, T]] =
    scope.has(key).flatMap(has => if (has) scope.get(key).map(Right(_)) else F.pure(Left(s"the run has no '${key.name}'")))
}
