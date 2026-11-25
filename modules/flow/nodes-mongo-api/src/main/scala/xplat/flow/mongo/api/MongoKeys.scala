package xplat.flow.mongo.api

import xplat.di.Key

/** The keys of what the plugin `mongo` publishes in the global container of services. A plugin that uses them depends on this
  * module (`flow-nodes-mongo-api`, `Provided` in a jar plugin) and requires `mongo`.
  */
object MongoKeys {

  /** The name of the plugin that publishes them: what a plugin that uses them puts in its `requires`. */
  val Plugin: String = "mongo"

  /** The packages of this module, which the plugin `mongo` exports. */
  val Package: String = "xplat.flow.mongo.api."

  def Pool[F[_]]: Key.Single[MongoPool[F]] = Key.single[MongoPool[F]]("mongo.pool")
}
