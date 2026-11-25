package xplat.flow.nodes

import cats.effect.{Async, Ref}
import cats.syntax.all._
import io.circe.Json
import xplat.di.Key

/** Values shared by every run of every flow, by key, with a time to live: for idempotency (a key per request already seen), counters
  * across runs, a cache of what a slow service answered. The plugin `state` publishes one in memory under [[KvStore.Service]]; a
  * plugin can publish another (Redis) instead.
  */
trait KvStore[F[_]] {

  def get(key: String): F[Option[Json]]

  /** Sets the value; with `onlyIfAbsent` it does not replace one that is there, and answers whether it set it. */
  def set(key: String, value: Json, ttlMillis: Option[Long], onlyIfAbsent: Boolean = false): F[Boolean]

  /** Adds `by` to the number at the key (0 if there is none) and gives the new value. The time to live is set when it is created. */
  def incr(key: String, by: BigDecimal, ttlMillis: Option[Long]): F[Either[String, BigDecimal]]

  /** Answers whether it was there. */
  def delete(key: String): F[Boolean]
}

object KvStore {

  def Service[F[_]]: Key.Single[KvStore[F]] = Key.single[KvStore[F]]("state.kv")

  private final case class Entry(value: Json, expiresAt: Option[Long]) {
    def alive(now: Long): Boolean = expiresAt.forall(_ > now)
  }

  /** In memory, in this process. What expired is not seen, and is removed now and then (every 1000 writes). */
  def memory[F[_]](implicit F: Async[F]): F[KvStore[F]] =
    Ref.of[F, (Map[String, Entry], Int)]((Map.empty, 0)).map { ref =>
      val now: F[Long] = F.realTime.map(_.toMillis)
      def write(f: (Map[String, Entry], Long) => (Map[String, Entry], Boolean)): F[Boolean] =
        now.flatMap(t =>
          ref.modify { case (m, writes) =>
            val (next, r) = f(m, t)
            val swept = if ((writes + 1) % 1000 == 0) next.filter(_._2.alive(t)) else next
            ((swept, writes + 1), r)
          }
        )
      new KvStore[F] {
        def get(key: String): F[Option[Json]] = now.flatMap(t => ref.get.map(_._1.get(key).filter(_.alive(t)).map(_.value)))
        def set(key: String, value: Json, ttl: Option[Long], onlyIfAbsent: Boolean): F[Boolean] =
          write { (m, t) =>
            if (onlyIfAbsent && m.get(key).exists(_.alive(t))) (m, false) else (m.updated(key, Entry(value, ttl.map(t + _))), true)
          }
        def incr(key: String, by: BigDecimal, ttl: Option[Long]): F[Either[String, BigDecimal]] =
          now.flatMap(t =>
            ref.modify { case (m, writes) =>
              m.get(key).filter(_.alive(t)) match {
                case Some(Entry(v, exp)) =>
                  v.asNumber.flatMap(_.toBigDecimal) match {
                    case Some(n) => ((m.updated(key, Entry(Json.fromBigDecimal(n + by), exp)), writes + 1), Right(n + by))
                    case None    => ((m, writes), Left(s"the value at '$key' is not a number"))
                  }
                case None => ((m.updated(key, Entry(Json.fromBigDecimal(by), ttl.map(t + _))), writes + 1), Right(by))
              }
            }
          )
        def delete(key: String): F[Boolean] = write((m, t) => (m - key, m.get(key).exists(_.alive(t))))
      }
    }
}
