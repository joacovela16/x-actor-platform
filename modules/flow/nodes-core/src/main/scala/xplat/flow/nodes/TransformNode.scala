package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.Json
import xplat.flow.model._

/** Builds a value with the shape of a template: a JSON where `${state.x}` takes a value of the state (keeping its type when the
  * text is only the reference) and `{"$expr": ...}` the result of an [[Expr]] over the state. It writes it as `result`.
  */
final class TransformNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = TransformNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = TransformNode.evaluate(input).pure[F]
}

object TransformNode {

  val Kind: String = "core.transform"
  val Result: String = "result"
  val ExprKey: String = "$expr"

  def template(json: Json): Json = json.hcursor.downField("template").focus.getOrElse(Json.Null)

  /** The `$expr` of the template, in order. */
  private def exprs(t: Json): List[Either[String, Expr]] =
    t.fold(
      Nil,
      _ => Nil,
      _ => Nil,
      _ => Nil,
      _.toList.flatMap(exprs),
      o => o(ExprKey).filter(_ => o.size == 1).map(e => List(Expr.parse(e))).getOrElse(o.values.toList.flatMap(exprs))
    )

  /** The template with the `$expr` evaluated; the references are left for [[Template]]. */
  private def evalExprs(t: Json, state: Json): Either[String, Json] =
    t.arrayOrObject(
      Right(t),
      vs => vs.foldLeft[Either[String, Vector[Json]]](Right(Vector.empty))((acc, v) => acc.flatMap(d => evalExprs(v, state).map(d :+ _))).map(Json.fromValues),
      o =>
        o(ExprKey).filter(_ => o.size == 1) match {
          case Some(e) => Expr.parse(e).flatMap(_.eval(state))
          case None =>
            o.toList.foldLeft[Either[String, List[(String, Json)]]](Right(Nil)) { case (acc, (k, v)) => acc.flatMap(d => evalExprs(v, state).map(x => d :+ (k -> x))) }.map(Json.fromFields)
        }
    )

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Data",
    label = "Transform",
    description = "Builds a value from a JSON template with ${state...} references and {\"$expr\": ...} expressions, and writes it as result.",
    config = ConfigSchema(
      List(ConfigSchema.Field("template", DataType.AnyJson, description = Some("Such as {\"id\": \"${state.order.id}\", \"total\": {\"$expr\": {\"mul\": [{\"path\": \"order.total\"}, 1.21]}}}")))
    ),
    sideEffects = SideEffects.Pure,
    defaultOutputs = _ => List(OutputDecl(Result, StatePath(List(Result)), DataType.AnyJson)),
    reads = json => (Template.reads(template(json)) ++ exprs(template(json)).collect { case Right(e) => e.paths }.flatten).distinct.map(StateRead(_, DataType.AnyJson)),
    checkParams = json =>
      (if (template(json).isNull) List("give a template") else Nil) ++ Template.problems(template(json)) ++ exprs(template(json)).collect { case Left(p) => s"$$expr: $p" }
  )

  def evaluate(input: NodeInput): NodeOutput =
    evalExprs(template(input.params), input.state).flatMap(Template.resolve(_, input)) match {
      case Left(problem) => NodeOutput.failed(problem)
      case Right(value)  => NodeOutput.ok(Map(Result -> value))
    }
}
