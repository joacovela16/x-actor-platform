package xplat.flow.mongo.api

import com.mongodb.client.MongoDatabase
import xplat.flow.nodes.Connections

/** The MongoDB clients of the server: one per resolved connection, shared by every node and instance. The plugin `mongo` publishes
  * it under [[MongoKeys.Pool]].
  */
trait MongoPool[F[_]] {

  /** Lends the database of this connection, on its client, while `f` runs. */
  def use[A](connection: Connections.Resolved)(f: MongoDatabase => F[A]): F[A]
}
