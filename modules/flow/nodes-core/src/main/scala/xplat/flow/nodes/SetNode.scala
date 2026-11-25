package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._

/** Sets values in the state without a script: each one is an [[Expr]] over the state (`{"add": [{"path": "n"}, 1]}`, a constant,
  * a path) and is written as the output of the same name, which goes where the node says.
  */
final class SetNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = SetNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = SetNode.evaluate(input).pure[F]
}

object SetNode {

  val Kind: String = "core.set"

  def values(json: Json): Either[String, List[(String, Expr)]] =
    json.hcursor.downField("values").focus.getOrElse(Json.obj()).asObject.toRight("values must be an object").flatMap { o =>
      o.toList.foldLeft[Either[String, List[(String, Expr)]]](Right(Nil)) { case (acc, (name, e)) =>
        acc.flatMap(done => Expr.parse(e).left.map(p => s"values.$name: $p").map(x => done :+ (name -> x)))
      }
    }

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Data",
    label = "Set",
    description = "Computes values from the state with expressions and writes them, each as an output of the same name.",
    config = ConfigSchema(
      List(ConfigSchema.Field("values", DataType.AnyJson, default = Some(Json.obj()), description = Some("Name -> expression, such as {\"count\": {\"add\": [{\"path\": \"count\", \"default\": 0}, 1]}}")))
    ),
    sideEffects = SideEffects.Pure,
    defaultOutputs = json => values(json).toOption.toList.flatten.map { case (n, _) => OutputDecl(n, StatePath(n.split('.').toList), DataType.AnyJson) },
    reads = json => values(json).toOption.toList.flatten.flatMap(_._2.paths).distinct.map(StateRead(_, DataType.AnyJson)),
    checkParams = json => values(json).left.toOption.toList
  )

  def evaluate(input: NodeInput): NodeOutput =
    values(input.params).flatMap { vs =>
      val wanted = if (input.outputs.isEmpty) vs else vs.filter { case (n, _) => input.outputs.exists(_.name == n) }
      wanted.foldLeft[Either[String, Map[String, Json]]](Right(Map.empty)) { case (acc, (n, e)) => acc.flatMap(m => e.eval(input.state).left.map(p => s"$n: $p").map(v => m + (n -> v))) }
    } match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(out)    => NodeOutput.ok(out)
    }
}
