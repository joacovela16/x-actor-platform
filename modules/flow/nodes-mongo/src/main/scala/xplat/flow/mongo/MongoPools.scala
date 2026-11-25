package xplat.flow.mongo

import cats.effect.{Async, Resource}
import cats.syntax.all._
import com.mongodb.client.{MongoClients, MongoDatabase}
import xplat.di.Container
import xplat.flow.mongo.api.{MongoKeys, MongoPool}
import xplat.flow.nodes.{ClientPool, Connections}

/** The [[MongoPool]] on the [[ClientPool]] of the server. */
object MongoPools {

  def kind[F[_]](implicit A: Async[F]): ClientPool.Kind[F, MongoDatabase] =
    new ClientPool.Kind[F, MongoDatabase] {
      val id = "mongodb"
      def open(c: Connections.Resolved, extra: String): Resource[F, MongoDatabase] =
        Resource.eval(A.fromEither(MongoKinds.client(c).leftMap(new IllegalArgumentException(_)))).flatMap { settings =>
          // Creating a client does not connect: a server that is down is an error of the node that uses it.
          Resource.make(A.blocking(MongoClients.create(settings.settings)))(client => A.blocking(client.close()).attempt.void).map(_.getDatabase(settings.database))
        }
    }

  def on[F[_]: Async](clients: ClientPool[F]): MongoPool[F] = {
    val k = kind[F]
    new MongoPool[F] {
      def use[A](c: Connections.Resolved)(f: MongoDatabase => F[A]): F[A] = clients.use(k, c)(f)
    }
  }

  /** The pool that the plugin `mongo` published in `services`, looked up on each use (it can be installed later than the user). */
  def published[F[_]: Async](services: Container[F]): MongoPool[F] =
    new MongoPool[F] {
      def use[A](c: Connections.Resolved)(f: MongoDatabase => F[A]): F[A] = services.get(MongoKeys.Pool[F]).flatMap(_.use(c)(f))
    }

  /** A pool of its own (for tests and for a server without a shared one). */
  def make[F[_]: Async]: Resource[F, MongoPool[F]] = ClientPool.make[F]().map(on[F])
}
