package xplat.flow.server

import xplat.di.Key
import xplat.flow.entity.EntityDef

/** The keys of what only the server has, in its container: the `persistence` core plugin publishes them. */
object ServerKeys {

  val Config: Key.Single[ServerConfig] = Key.single[ServerConfig]("flow.server-config")

  /** The entities of the business model defined in code, which the UI cannot change. */
  val CodeEntities: Key.Single[List[EntityDef]] = Key.single[List[EntityDef]]("flow.code-entities")
}
