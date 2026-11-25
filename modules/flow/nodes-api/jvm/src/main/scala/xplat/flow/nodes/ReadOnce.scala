package xplat.flow.nodes

import cats.effect.kernel.{Ref, Sync}
import cats.syntax.functor._

/** A value that can be taken once: the body of a request, which is a stream of what the client sends. */
final class ReadOnce[F[_]: Sync, A] private (slot: Ref[F, Option[A]], what: String) {
  def take: F[Either[String, A]] =
    slot.getAndSet(None).map(_.toRight(s"$what was already read: read it with one node and connect its output to every branch"))
}

object ReadOnce {
  def of[F[_]: Sync, A](value: A, what: String): F[ReadOnce[F, A]] = Ref.of[F, Option[A]](Some(value)).map(new ReadOnce[F, A](_, what))
}
