package xplat.flow.nodes

import cats.effect.{Async, Ref}
import cats.syntax.all._
import xplat.di.Key

import scala.concurrent.duration._

/** Locks by key between runs, so two instances do not work on the same thing at once (the same account, the same file). A lock is a
  * lease: it is freed when its owner releases it or when its time ends, so a run that dies does not keep it forever.
  */
trait Locks[F[_]] {

  /** Takes the lock for `owner` for `leaseMillis`, waiting up to `waitMillis` if another has it. Whether it took it. The owner that
    * has it takes it again (and extends it).
    */
  def acquire(key: String, owner: String, leaseMillis: Long, waitMillis: Long): F[Boolean]

  /** Frees it if `owner` has it; whether it had it. */
  def release(key: String, owner: String): F[Boolean]
}

object Locks {

  def Service[F[_]]: Key.Single[Locks[F]] = Key.single[Locks[F]]("state.locks")

  /** In this process. A waiting one looks again every 50 ms. */
  def memory[F[_]](implicit F: Async[F]): F[Locks[F]] =
    Ref.of[F, Map[String, (String, Long)]](Map.empty).map { ref =>
      val now: F[Long] = F.realTime.map(_.toMillis)
      new Locks[F] {
        private def tryTake(key: String, owner: String, lease: Long): F[Boolean] =
          now.flatMap(t =>
            ref.modify { m =>
              m.get(key) match {
                case Some((o, until)) if o != owner && until > t => (m, false)
                case _                                         => (m.updated(key, (owner, t + lease)), true)
              }
            }
          )
        def acquire(key: String, owner: String, lease: Long, waitMillis: Long): F[Boolean] =
          now.flatMap { start =>
            def loop: F[Boolean] = tryTake(key, owner, lease).flatMap {
              case true => F.pure(true)
              case false =>
                now.flatMap(t => if (t - start >= waitMillis) F.pure(false) else F.sleep(math.min(50L, waitMillis - (t - start)).millis) >> loop)
            }
            loop
          }
        def release(key: String, owner: String): F[Boolean] =
          ref.modify(m => if (m.get(key).exists(_._1 == owner)) (m - key, true) else (m, false))
      }
    }
}
