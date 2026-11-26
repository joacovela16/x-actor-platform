package xplat.flow.http

import io.circe.Json
import org.http4s.HttpRoutes
import xplat.di.Key

/** The keys of the stores of the server in its container, which the core plugins of the server publish. */
object HttpKeys {

  /** Where a store keeps what it has, by name; `restricted` for one with secrets. Nothing keeps it only in memory. */
  type Slots[F[_]] = (String, Boolean) => Option[JsonSlot[F]]

  def Slots[F[_]]: Key.Single[Slots[F]] = Key.single[Slots[F]]("flow.slots")

  def Secrets[F[_]]: Key.Single[SecretStore[F]] = Key.single[SecretStore[F]]("flow.secrets")

  /** The connections as the API edits them (the nodes use [[xplat.flow.plugin.FlowKeys.Connections]]). */
  def ConnectionStore[F[_]]: Key.Single[ConnectionStore[F]] = Key.single[ConnectionStore[F]]("flow.connection-store")

  def Triggers[F[_]]: Key.Single[TriggerRegistry[F]] = Key.single[TriggerRegistry[F]]("flow.triggers")

  /** What the consumers of the `queue` triggers are doing. */
  def TriggerStates[F[_]]: Key.Single[TriggerSources.View[F]] = Key.single[TriggerSources.View[F]]("flow.trigger-states")

  def Drafts[F[_]]: Key.Single[FlowDrafts[F]] = Key.single[FlowDrafts[F]]("flow.drafts")

  def EntityStore[F[_]]: Key.Single[EntityStore[F]] = Key.single[EntityStore[F]]("flow.entity-store")

  /** How the plugins loaded, as the API shows it. */
  val Plugins: Key.Single[Json] = Key.single[Json]("flow.plugin-statuses")

  /** Everything the HTTP server answers: the routes of [[HttpEndpoints.Routes]], the UI, and the login in front. */
  def App[F[_]]: Key.Single[HttpRoutes[F]] = Key.single[HttpRoutes[F]]("flow.http.app")
}
