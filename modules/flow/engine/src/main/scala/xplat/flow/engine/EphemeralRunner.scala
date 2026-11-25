package xplat.flow.engine

import xplat.di.Container
import cats.effect.Temporal
import cats.syntax.all._
import io.circe.Json
import xplat.flow.engine.InstanceEvent._
import xplat.flow.engine.InstanceState.{NodeStatus, Status}
import xplat.flow.model._
import xplat.flow.nodes.NodeRegistry

import scala.concurrent.duration.FiniteDuration

/** Runs an ephemeral flow (see [[FlowMode.Ephemeral]]): the same rules as an instance, with [[InstanceMachine]], but the state is
  * kept in memory and nothing goes to the journal or to the audit. The nodes that are ready at the same time run at the same time.
  */
object EphemeralRunner {

  /** How a run went.
    *
    * @param finished
    *   the nodes that finished, in the order they did, with the port they left through (`error` if they failed).
    * @param error
    *   the error of the first node that failed and that nothing took through its error port.
    */
  final case class Result(id: String, status: Status, state: Json, finished: List[Result.Step], error: Option[String]) {

    /** The first node of `kind` that succeeded: the one whose answer a request gets. */
    def first(kind: String): Option[Result.Step] = finished.find(s => s.kind == kind && s.port != Port.Error)
  }

  object Result {
    final case class Step(nodeId: String, kind: String, port: String)
  }

  /** The part of `flow` that hangs from `entry`: the nodes reachable from it, and the edges among them. Another way in of the same
    * flow (another endpoint) does not run.
    */
  def from(flow: FlowDef, entry: String): FlowDef = {
    val next = flow.edges.groupBy(_.from)
    def reach(pending: List[String], seen: Set[String]): Set[String] = pending match {
      case Nil                     => seen
      case n :: rest if seen(n)    => reach(rest, seen)
      case n :: rest               => reach(next.getOrElse(n, Nil).map(_.to) ++ rest, seen + n)
    }
    val kept = reach(List(entry), Set.empty)
    flow.copy(nodes = flow.nodes.filter(n => kept(n.id)), edges = flow.edges.filter(e => kept(e.from) && kept(e.to)))
  }

  /** Runs `flow` from `state`, the state it starts with (the request, for an HTTP way in), until it ends. The whole run has
    * `deadline` (each node has `nodeTimeout` too); when it runs out, it fails.
    */
  def run[F[_]](
      id: String,
      flow: FlowDef,
      state: Json,
      registry: NodeRegistry[F],
      redactor: Redactor,
      types: Types,
      nodeTimeout: FiniteDuration,
      deadline: FiniteDuration,
      parallelism: Int = 8,
      scope: Option[Container[F]] = None
  )(implicit F: Temporal[F]): F[Result] = {
    val catalog = registry.catalog

    def kindOf(s: InstanceState, nodeId: String): String = s.graph.flatMap(_.nodes.find(_.id == nodeId)).map(_.kind).getOrElse("")

    def steps(s: InstanceState, events: List[InstanceEvent]): List[Result.Step] = events.collect {
      case NodeSucceeded(n, port, _, _, _, _, _, _) => Result.Step(n, kindOf(s, n), port)
      case NodeFailed(n, _, _, _, _, _)             => Result.Step(n, kindOf(s, n), Port.Error)
    }

    def result(s: InstanceState, done: Vector[Result.Step]): Result = {
      val error =
        if (s.status != Status.Failed) None
        else s.nodes.toList.sortBy(_._1).collectFirst { case (_, r) if r.status == NodeStatus.Failed => r.error.getOrElse("it failed") }
      Result(id, s.status, s.state, done.toList, error)
    }

    def loop(s: InstanceState, done: Vector[Result.Step], guard: Int): F[Result] =
      F.realTime.map(_.toMillis).flatMap { now =>
        val adv = InstanceMachine.advance(s, catalog, redactor, now)
        val decided = done ++ steps(adv.state, adv.events)
        if (adv.state.status != Status.Running) F.pure(result(adv.state, decided))
        else if (adv.launches.isEmpty || guard <= 0) F.pure(result(adv.state.copy(status = Status.Failed), decided))
        else
          F.parTraverseN(parallelism)(adv.launches)(l => NodeExecutor.run(registry, nodeTimeout, scope)(l).map(l -> _)).flatMap { answers =>
            F.realTime.map(_.toMillis).flatMap { at =>
              val (next, more) = answers.foldLeft((adv.state, Vector.empty[Result.Step])) { case ((st, acc), (l, answer)) =>
                // A node that asks to wait is refused by the validator; if one does anyway, it fails here.
                val fixed = answer.flatMap(o => if (o.suspendUntil.isDefined) Left("an ephemeral flow cannot wait") else Right(o))
                val events = InstanceMachine.complete(st, l.nodeId, l.attempt, fixed, catalog, at, types)
                val after = events.foldLeft(st)(InstanceMachine.apply)
                (after, acc ++ steps(after, events))
              }
              loop(next, decided ++ more, guard - 1)
            }
          }
      }

    F.realTime.map(_.toMillis).flatMap { now =>
      val plan = StreamSegments.condense(flow, catalog)
      val start = Started(flow.id, flow.revision, flow, state, Origin.Manual(Some("ephemeral")), now, Some(plan).filter(_ != flow))
      // The state it starts with is given as it is: it is not made of declared inputs, as an instance's is.
      val started = InstanceMachine(InstanceMachine.empty(id), start)
      val initial = started.copy(state = started.state.deepMerge(state))
      F.timeoutTo(
        loop(initial, Vector.empty, guard = flow.nodes.size * 4 + 8),
        deadline,
        F.pure(Result(id, Status.Failed, initial.state, Nil, Some(s"it did not finish in $deadline")))
      )
    }
  }
}
