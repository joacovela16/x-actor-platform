package xplat.flow.http

import cats.effect.Async
import cats.syntax.all._
import org.http4s.{HttpRoutes, Request, Response, Status}
import org.http4s.circe.CirceEntityEncoder._
import xplat.di.{Container, Key}
import xplat.flow.model.HookPath

/** Something that serves requests under the prefix of the hooks: the HTTP triggers, the `core.http-in` nodes of the ephemeral
  * flows, or what a plugin brings. They are services of the server's container, under [[HttpEndpoints.Endpoints]]: whoever wants to
  * serve endpoints installs one, and the routes of the hooks ask all of them on each request (so what they serve can change while
  * the server runs).
  */
trait HttpEndpoints[F[_]] {

  /** What serves `method` (in upper case) and `path` (its segments, under the prefix), if this source has it. */
  def route(method: String, path: List[String]): F[Option[HttpEndpoints.Match[F]]]
}

object HttpEndpoints {

  /** An endpoint that serves a request.
    *
    * @param template
    *   the path it serves: when several sources serve a request, the most specific wins (see [[HookPath.specificity]]).
    * @param priority
    *   among those as specific, the lowest wins: the triggers are [[Priority.Trigger]], the ephemeral flows [[Priority.Ephemeral]].
    * @param serve
    *   answers the request.
    */
  final case class Match[F[_]](template: List[Int], priority: Int, serve: Request[F] => F[Response[F]])

  object Priority {
    val Trigger: Int = 0
    val Ephemeral: Int = 10
    val Plugin: Int = 20
  }

  /** The sources of endpoints installed in the container. */
  def Endpoints[F[_]]: Key.Multiple[HttpEndpoints[F]] = Key.multiple[HttpEndpoints[F]]("flow.http.endpoints")

  /** The routes of the server (the API, the UI, what a plugin adds), all of them under one HTTP server. */
  def Routes[F[_]]: Key.Multiple[HttpRoutes[F]] = Key.multiple[HttpRoutes[F]]("flow.http.routes")

  /** A problem as the API answers it: `{errors: [{code, node, message}]}`. */
  def problem(code: String, message: String): io.circe.Json =
    io.circe.Json.obj("errors" -> io.circe.Json.arr(io.circe.Json.obj("code" -> io.circe.Json.fromString(code), "node" -> io.circe.Json.Null, "message" -> io.circe.Json.fromString(message))))

  /** One source made of several: the best of what they serve (see [[routes]]). */
  def all[F[_]](sources: List[HttpEndpoints[F]])(implicit F: cats.Monad[F]): HttpEndpoints[F] = new HttpEndpoints[F] {
    def route(method: String, path: List[String]): F[Option[Match[F]]] =
      sources.traverse(_.route(method, path)).map(_.flatten.minByOption(m => (m.template, m.priority))(order))
  }

  private val order: Ordering[(List[Int], Int)] = Ordering.Tuple2(Ordering.Implicits.seqOrdering[List, Int], Ordering.Int)

  /** The sources installed in `services`, as they are now. */
  def installed[F[_]: Async](services: Container[F]): F[List[HttpEndpoints[F]]] = services.get(Endpoints[F]).flatMap(_.current)

  /** The routes under `prefix`: each request goes to the best of what `sources` serve, or is answered 404. */
  def routes[F[_]](prefix: String, sources: F[List[HttpEndpoints[F]]])(implicit F: Async[F]): HttpRoutes[F] = {
    val prefixSegments = HookPath.split(prefix)
    HttpRoutes.of[F] {
      case req if req.pathInfo.segments.map(_.decoded()).startsWith(prefixSegments) =>
        val path = req.pathInfo.segments.drop(prefixSegments.length).map(_.decoded()).toList
        val method = req.method.name.toUpperCase
        sources.flatMap(_.traverse(_.route(method, path))).flatMap { found =>
          found.flatten.minByOption(m => (m.template, m.priority))(order) match {
            case Some(m) => m.serve(req)
            case None =>
              F.pure(Response[F](Status.NotFound).withEntity(problem("not-found", s"nothing serves $method /${(prefixSegments ++ path).mkString("/")}")))
          }
        }
    }
  }
}
