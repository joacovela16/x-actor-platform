package xplat.flow.nodes

import fs2.Stream
import io.circe.Json

/** The body of the request that an ephemeral run serves, unread: what the client sends, read as it arrives. It is in the
  * container of the run ([[RunScope.RequestBody]]); the state has only a handle ([[RequestBody.handle]]) at `request.body`.
  */
final case class RequestBody[F[_]](bytes: Stream[F, Byte], contentType: Option[String], length: Option[Long])

object RequestBody {

  /** The key of a handle in the state: `request.body` is `{"$stream": "body", "contentType": ..., "length": ...}`. */
  val HandleKey: String = "$stream"

  def handle(contentType: Option[String], length: Option[Long]): Json =
    Json.obj(HandleKey -> Json.fromString("body"), "contentType" -> contentType.fold(Json.Null)(Json.fromString), "length" -> length.fold(Json.Null)(Json.fromLong))

  def isHandle(value: Json): Boolean = value.hcursor.downField(HandleKey).succeeded
}
