package xplat.flow.s3

import xplat.di.Container
import xplat.flow.plugin.FlowServices._

import cats.effect.kernel.{Async, Resource}
import xplat.flow.nodes.ConnectionKind
import xplat.flow.plugin.FlowPlugin

import java.nio.file.Path

/** The built-in plugin `storage` (its kinds are `storage.s3.*`): put, get, delete and list objects of an S3 bucket (or MinIO, R2...). `files` is the directory of files
  * of the server, which put and get can use instead of the state.
  */
final class S3Plugin(files: Option[Path] = None) extends FlowPlugin {
  override def install[F[_]: Async](services: Container[F]): Resource[F, FlowPlugin.Installed[F]] =
    Resource.pure(FlowPlugin.Installed(S3Node.descriptors.map(new S3Node[F](_, services.connections, files))))

  override def connectionKinds: List[ConnectionKind] = List(S3Node.kind)
}

object S3Plugin {
  val Name: String = "storage"
}
