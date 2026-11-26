package xplat.flow.auth

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.model.{ConfigSchema, DataType}
import xplat.flow.nodes.ConnectionKind
import xplat.flow.plugin.FlowPlugin

/** The built-in plugin `auth`: `auth.pac4j`, which authenticates a request with pac4j, and the connections it uses (`auth.jwt`). */
final class AuthPlugin extends FlowPlugin {

  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.eval(JwtVerifier.Cache.make[F]()).map(cache => FlowPlugin.Installed(List(new Pac4jNode[F](services.connections, cache))))

  override def connectionKinds: List[ConnectionKind] = List(AuthPlugin.Jwt)
}

object AuthPlugin {

  val Name: String = "auth"

  val Jwt: ConnectionKind = ConnectionKind(
    "auth.jwt",
    "JWT / OIDC",
    ConfigSchema(
      List(
        ConfigSchema.Field("issuer", DataType.Str, required = false, description = Some("The issuer the tokens must have (iss), e.g. https://keycloak/realms/app")),
        ConfigSchema.Field("audience", DataType.Str, required = false, description = Some("An audience the tokens must have (aud)")),
        ConfigSchema.Field("jwksUrl", DataType.Str, required = false, description = Some("Where the public keys of the issuer are (JWKS)")),
        ConfigSchema.Field("secret", DataType.Str, required = false, secret = true, description = Some("A shared secret (HS256), instead of a JWKS")),
        ConfigSchema.Field("rolesClaim", DataType.Str, required = false, description = Some("The claim with the roles, dotted: roles, realm_access.roles..."))
      )
    )
  )
}
