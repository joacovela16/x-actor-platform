package xplat.flow.http

import cats.data.{Kleisli, OptionT}
import cats.effect.{Async, Ref}
import cats.syntax.all._
import io.circe.Json
import io.circe.syntax._
import org.http4s._
import org.http4s.circe._
import org.http4s.dsl.Http4sDsl
import org.typelevel.ci.CIString

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import scala.concurrent.duration._

/** The login of the UI and of the API. The users are given to the server (`FLOW_USERS`, with the hashes of [[Passwords]]); a user that
  * logs in gets a session in a cookie, `<user>|<expiry>|<HMAC>`, signed with the secret of the server: nothing is kept on the server,
  * so it works with several replicas that share the secret. The cookie is `HttpOnly` (a script cannot read it) and `SameSite=Lax`
  * (another site cannot make the browser send it with a POST).
  *
  * What it protects: `/api/...` and `/metrics`. What stays open: the UI files (it shows the login), `/api/auth/...`, and the HTTP
  * triggers, which have their own auth.
  */
object UiAuth {

  /** @param users
    *   user -> hash of its password.
    * @param secure
    *   the cookie is sent only over HTTPS (behind a tunnel or a proxy with TLS).
    */
  final case class Config(users: Map[String, String], secret: Array[Byte], ttl: FiniteDuration = 7.days, secure: Boolean = false)

  val Cookie: String = "flow_session"

  private val b64 = Base64.getUrlEncoder.withoutPadding

  private def sign(secret: Array[Byte], text: String): String = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(secret, "HmacSHA256"))
    b64.encodeToString(mac.doFinal(text.getBytes(UTF_8)))
  }

  def session(config: Config, user: String, now: Long): String = {
    val body = s"${b64.encodeToString(user.getBytes(UTF_8))}|${now + config.ttl.toMillis}"
    s"$body|${sign(config.secret, body)}"
  }

  /** The user of a session that is valid now, and still configured (a removed user loses its sessions). */
  def user(config: Config, token: String, now: Long): Option[String] =
    token.split('|') match {
      case Array(u, exp, sig) if MessageDigest.isEqual(sign(config.secret, s"$u|$exp").getBytes(UTF_8), sig.getBytes(UTF_8)) =>
        for {
          e <- exp.toLongOption if e > now
          name <- scala.util.Try(new String(Base64.getUrlDecoder.decode(u), UTF_8)).toOption if config.users.contains(name)
        } yield name
      case _ => None
    }

  private def cookie(config: Config, value: String, maxAge: Long): ResponseCookie =
    ResponseCookie(Cookie, value, maxAge = Some(maxAge), path = Some("/"), httpOnly = true, secure = config.secure, sameSite = Some(SameSite.Lax))

  /** Whether a path needs a session. */
  def guarded(path: String): Boolean =
    (path.startsWith("/api/") || path == "/api" || path == "/metrics") && !path.startsWith("/api/auth/")

  /** The failed logins of each user in the last 15 minutes: after 5, every attempt waits more, up to 30 s. */
  final class Throttle[F[_]](failures: Ref[F, Map[String, List[Long]]])(implicit F: Async[F]) {
    def before(user: String, now: Long): F[Unit] =
      failures.get.map(_.getOrElse(user, Nil).count(_ > now - 15.minutes.toMillis)).flatMap { n =>
        if (n < 5) F.unit else F.sleep(math.min(30L, 1L << math.min(n - 5, 5)).seconds)
      }
    def failed(user: String, now: Long): F[Unit] = failures.update(m => m.updated(user, now :: m.getOrElse(user, Nil).filter(_ > now - 15.minutes.toMillis).take(50)))
    def ok(user: String): F[Unit] = failures.update(_ - user)
  }

  /** `/api/auth/login`, `/api/auth/logout` and `/api/auth/me`, and `routes` behind the check of the session. Without users it
    * lets everything through: the server says so when it starts.
    */
  def apply[F[_]](config: Config, routes: HttpRoutes[F])(implicit F: Async[F]): F[HttpRoutes[F]] =
    Ref.of[F, Map[String, List[Long]]](Map.empty).map(new Throttle[F](_)).map { throttle =>
      val dsl = new Http4sDsl[F] {}
      import dsl._
      val now: F[Long] = F.realTime.map(_.toMillis)
      def current(req: Request[F], t: Long): Option[String] = req.cookies.find(_.name == Cookie).flatMap(c => user(config, c.content, t))

      val auth = HttpRoutes.of[F] {
        case req @ POST -> Root / "api" / "auth" / "login" =>
          req.as[Json].attempt.flatMap {
            case Left(_) => BadRequest(Json.obj("error" -> "the body must be {username, password}".asJson))
            case Right(body) =>
              val name = body.hcursor.get[String]("username").getOrElse("").trim
              val password = body.hcursor.get[String]("password").getOrElse("")
              for {
                t <- now
                _ <- throttle.before(name, t)
                // The same work whether the user exists or not.
                ok <- F.blocking(Passwords.verify(password, config.users.getOrElse(name, Passwords.decoy)) && config.users.contains(name))
                r <-
                  if (ok) throttle.ok(name) >> Ok(Json.obj("user" -> name.asJson)).map(_.addCookie(cookie(config, session(config, name, t), config.ttl.toSeconds)))
                  else throttle.failed(name, t) >> F.pure(Response[F](Status.Unauthorized).withEntity(Json.obj("error" -> "wrong user or password".asJson)))
              } yield r
          }
        case POST -> Root / "api" / "auth" / "logout" => Ok(Json.obj()).map(_.addCookie(cookie(config, "", 0)))
        case req @ GET -> Root / "api" / "auth" / "me" =>
          now.flatMap { t =>
            if (config.users.isEmpty) Ok(Json.obj("user" -> Json.Null, "required" -> false.asJson))
            else
              current(req, t) match {
                case Some(u) => Ok(Json.obj("user" -> u.asJson, "required" -> true.asJson))
                case None    => F.pure(Response[F](Status.Unauthorized).withEntity(Json.obj("error" -> "log in".asJson, "required" -> true.asJson)))
              }
          }
      }

      val guardedRoutes: HttpRoutes[F] = Kleisli { (req: Request[F]) =>
        if (config.users.isEmpty || !guarded(req.pathInfo.renderString)) routes(req)
        else
          OptionT.liftF(now).flatMap { t =>
            current(req, t) match {
              case Some(u) => routes(req.putHeaders(Header.Raw(CIString("X-Flow-User"), u)))
              case None    => OptionT.pure[F](Response[F](Status.Unauthorized).withEntity(Json.obj("error" -> "log in".asJson)))
            }
          }
      }
      auth <+> guardedRoutes
    }
}
