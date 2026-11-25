package xplat.flow.nodes

import cats.effect.kernel.{Ref, Sync}
import cats.syntax.functor._

/** Variables that the nodes of a run share, by name, with their type in the name ([[RunVars.Var]]): one node sets what another
  * reads later, without going through the state. They live while the run does (see [[RunScope]]).
  */
final class RunVars[F[_]: Sync] private (values: Ref[F, Map[String, Any]]) {

  def get[T](v: RunVars.Var[T]): F[Option[T]] = values.get.map(_.get(v.name).map(_.asInstanceOf[T]))

  def set[T](v: RunVars.Var[T], value: T): F[Unit] = values.update(_.updated(v.name, value))

  /** Changes the value, starting from `initial` if there is none, and gives the new one. */
  def update[T](v: RunVars.Var[T], initial: => T)(f: T => T): F[T] =
    values.modify { m =>
      val next = f(m.get(v.name).map(_.asInstanceOf[T]).getOrElse(initial))
      (m.updated(v.name, next), next)
    }

  def remove(v: RunVars.Var[_]): F[Unit] = values.update(_ - v.name)

  def names: F[Set[String]] = values.get.map(_.keySet)
}

object RunVars {

  /** A variable: its name, which must be unique in a run (two with the same name and different types are the same variable),
    * and its type.
    */
  final case class Var[T](name: String)

  def make[F[_]: Sync]: F[RunVars[F]] = Ref.of[F, Map[String, Any]](Map.empty).map(new RunVars[F](_))
}
