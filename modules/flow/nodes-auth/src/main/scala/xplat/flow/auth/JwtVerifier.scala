package xplat.flow.auth

import cats.effect.kernel.{Async, Ref}
import cats.syntax.all._
import com.nimbusds.jose.jwk.{ECKey, JWKSet, RSAKey}
import com.nimbusds.jwt.JWTParser
import io.circe.{Json, JsonObject}
import org.pac4j.jwt.config.signature.{ECSignatureConfiguration, RSASignatureConfiguration, SecretSignatureConfiguration, SignatureConfiguration}
import org.pac4j.jwt.credentials.authenticator.JwtAuthenticator
import xplat.flow.nodes.Connections

import java.net.URI
import java.security.KeyPair
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Checks JWTs with pac4j's [[JwtAuthenticator]]: the signature, against the keys of a JWKS or a shared secret, and the expiry. Then,
  * if the settings say so, the issuer and the audience.
  */
final class JwtVerifier[F[_]](settings: JwtVerifier.Settings, authenticator: JwtAuthenticator)(implicit F: Async[F]) {

  def verify(token: String): F[Either[String, Pac4jNode.Profile]] =
    F.blocking {
      Option(authenticator.validateToken(token)) match {
        case None => Left("the token is not valid: bad signature, expired or malformed")
        case Some(profile) =>
          val claims = JwtVerifier.claims(token)
          val issuer = claims("iss").flatMap(_.asString)
          val audience = claims("aud").toList.flatMap(a => a.asString.toList ++ a.asArray.toList.flatten.flatMap(_.asString))
          if (settings.issuer.exists(i => !issuer.contains(i))) Left(s"the issuer is ${issuer.getOrElse("missing")}, not ${settings.issuer.get}")
          else if (settings.audience.exists(a => !audience.contains(a))) Left(s"the audience does not include ${settings.audience.get}")
          else {
            val roles = JwtVerifier.at(Json.fromJsonObject(claims), settings.rolesClaim).toList.flatMap(r => r.asArray.toList.flatten.flatMap(_.asString) ++ r.asString.toList.flatMap(_.split("[ ,]+").filter(_.nonEmpty)))
            Right(Pac4jNode.Profile(Option(profile.getId).getOrElse(""), roles.distinct, claims))
          }
      }
    }.handleError(e => Left(s"the token is not valid: ${Option(e.getMessage).getOrElse(e.toString)}"))
}

object JwtVerifier {

  /** What a connection of kind `auth.jwt` says. One of `jwksUrl` and `secret` is needed. */
  final case class Settings(issuer: Option[String], audience: Option[String], jwksUrl: Option[String], secret: Option[String], rolesClaim: String)

  object Settings {
    def of(c: Connections.Resolved): Either[String, Settings] = {
      val s = Settings(c.text("issuer"), c.text("audience"), c.text("jwksUrl"), c.secrets.get("secret").filter(_.nonEmpty), c.text("rolesClaim").getOrElse("roles"))
      if (s.jwksUrl.isEmpty && s.secret.isEmpty) Left("it needs a jwksUrl or a secret")
      else if (s.secret.exists(_.getBytes("UTF-8").length < 32)) Left("the secret must have at least 32 bytes (HS256)")
      else Right(s)
    }
  }

  /** The claims of a token, without checking it. */
  def claims(token: String): JsonObject =
    io.circe.parser.parse(JWTParser.parse(token).getJWTClaimsSet.toString).toOption.flatMap(_.asObject).getOrElse(JsonObject.empty)

  /** The value at a dotted path (`realm_access.roles`). */
  def at(json: Json, path: String): Option[Json] = path.split('.').foldLeft(Option(json))((j, k) => j.flatMap(_.hcursor.downField(k).focus))

  private def configurations(settings: Settings): List[SignatureConfiguration] = {
    val shared = settings.secret.toList.map(s => new SecretSignatureConfiguration(s): SignatureConfiguration)
    val keys = settings.jwksUrl.toList.flatMap { url =>
      JWKSet.load(URI.create(url).toURL).getKeys.asScala.toList.collect {
        case k: RSAKey => new RSASignatureConfiguration(new KeyPair(k.toRSAPublicKey, null)): SignatureConfiguration
        case k: ECKey  => new ECSignatureConfiguration(new KeyPair(k.toECPublicKey, null)): SignatureConfiguration
      }
    }
    shared ++ keys
  }

  /** The verifiers by connection, made again when the settings change or after `ttl` (the issuer may rotate its keys). */
  final class Cache[F[_]](ref: Ref[F, Map[String, (Settings, Long, JwtVerifier[F])]], ttl: FiniteDuration)(implicit F: Async[F]) {
    def get(connection: String, settings: Settings): F[JwtVerifier[F]] =
      F.realTime.map(_.toMillis).flatMap { now =>
        ref.get.map(_.get(connection)).flatMap {
          case Some((s, at, v)) if s == settings && now - at < ttl.toMillis => F.pure(v)
          case _ =>
            F.blocking {
              val authenticator = new JwtAuthenticator(configurations(settings).asJava)
              new JwtVerifier[F](settings, authenticator)
            }.flatTap(v => ref.update(_.updated(connection, (settings, now, v))))
        }
      }
  }

  object Cache {
    def make[F[_]: Async](ttl: FiniteDuration = 10.minutes): F[Cache[F]] = Ref.of[F, Map[String, (Settings, Long, JwtVerifier[F])]](Map.empty).map(new Cache[F](_, ttl))
  }
}
