package xplat.flow.nodes

import cats.effect.Async
import cats.syntax.all._
import io.circe.Json
import xplat.di.Container
import xplat.flow.model._
import xplat.flow.nodes.{StateDescriptors => D}

/** The nodes of shared state ([[StateDescriptors]]): variables of the run (in the container of the run), keys shared by every run
  * ([[KvStore]]) and locks between instances ([[Locks]]).
  */
final class StateNode[F[_]](val descriptor: NodeDescriptor, kv: KvStore[F], locks: Locks[F])(implicit F: Async[F]) extends ScopedNodeType[F] {

  private def fail(problem: String): F[NodeOutput] = F.pure(NodeOutput.failed(problem))

  private def textOf(input: NodeInput, field: String): Either[String, String] =
    D.text(input.params, field).toRight(s"give $field").flatMap(t => Template.resolve(Json.fromString(t), input)).map(j => j.asString.getOrElse(j.noSpaces))

  private def valueOf(input: NodeInput): Either[String, Json] = Template.resolve(input.params.hcursor.downField("value").focus.getOrElse(Json.Null), input)

  private def by(input: NodeInput): BigDecimal = input.params.hcursor.get[BigDecimal]("by").getOrElse(BigDecimal(1))

  private def value(v: Json, port: String = Port.Out): NodeOutput = NodeOutput(Map(D.Value -> v), port)

  def run(input: NodeInput): F[NodeOutput] =
    if (descriptor.category == D.VarsCategory) RunVars.make[F].flatMap(vars => runVars(input, vars)) else runShared(input)

  def run(input: NodeInput, scope: Container[F]): F[NodeOutput] =
    if (descriptor.category == D.VarsCategory) RunScope.find(scope, RunScope.Vars[F]).flatMap {
      case Left(problem) => fail(problem)
      case Right(vars)   => runVars(input, vars)
    }
    else runShared(input)

  private def runVars(input: NodeInput, vars: RunVars[F]): F[NodeOutput] =
    D.text(input.params, "name") match {
      case None => fail("give name")
      case Some(name) =>
        val v = RunVars.Var[Json](name)
        descriptor.kind match {
          case "vars.get" => vars.get(v).map(_.fold(NodeOutput.via(D.Missing))(value(_, D.Found)))
          case "vars.set" => valueOf(input).fold(fail, x => vars.set(v, x).as(NodeOutput.ok()))
          case _ =>
            vars.get(v).flatMap {
              case Some(x) if x.asNumber.isEmpty => fail(s"the variable '$name' is not a number")
              case _ =>
                vars.update(v, Json.fromInt(0))(x => Json.fromBigDecimal(x.asNumber.flatMap(_.toBigDecimal).getOrElse(BigDecimal(0)) + by(input))).map(value(_))
            }
        }
    }

  private def runShared(input: NodeInput): F[NodeOutput] =
    (textOf(input, "key"), D.duration(input.params, "ttl")).tupled match {
      case Left(problem) => fail(problem)
      case Right((key, ttl)) =>
        descriptor.kind match {
          case "kv.get" => kv.get(key).map(_.fold(NodeOutput.via(D.Missing))(value(_, D.Found)))
          case "kv.set" =>
            val once = input.params.hcursor.get[Boolean]("onlyIfAbsent").contains(true)
            valueOf(input).fold(fail, x => kv.set(key, x, ttl, once).map(set => NodeOutput.via(if (set) Port.Out else D.Exists)))
          case "kv.incr"   => kv.incr(key, by(input), ttl).map(_.fold(NodeOutput.failed, n => value(Json.fromBigDecimal(n))))
          case "kv.delete" => kv.delete(key).as(NodeOutput.ok())
          case "lock.acquire" =>
            (D.duration(input.params, "lease"), D.duration(input.params, "wait")).tupled match {
              case Left(problem) => fail(problem)
              case Right((lease, waits)) =>
                locks.acquire(key, owner(input), lease.getOrElse(5 * 60000L), waits.getOrElse(0L)).map(ok => NodeOutput.via(if (ok) D.Acquired else D.Busy))
            }
          case _ => locks.release(key, owner(input)).as(NodeOutput.ok())
        }
    }

  /** The instance holds the lock, so any of its nodes releases it. */
  private def owner(input: NodeInput): String = if (input.instanceId.nonEmpty) input.instanceId else "-"
}

object StateNode {

  def all[F[_]: Async](kv: KvStore[F], locks: Locks[F]): List[NodeType[F]] = StateDescriptors.all.map(new StateNode[F](_, kv, locks))
}
