package xplat.flow.nodes

import cats.Applicative
import cats.syntax.applicative._
import io.circe.{Decoder, DecodingFailure, Json}
import xplat.flow.model._

/** Branches in several ways: goes on through the first case that matches, or through `default`. A case matches when its value
  * equals the `value` of the node (`equals`), or when its condition over the state is true (`when`, an [[Expr]]).
  */
final class SwitchNode[F[_]: Applicative] extends NodeType[F] {

  val descriptor: NodeDescriptor = SwitchNode.descriptor

  def run(input: NodeInput): F[NodeOutput] = SwitchNode.evaluate(input).pure[F]
}

object SwitchNode {

  val Kind: String = "core.switch"
  val Default: String = "default"

  final case class Case(port: String, equals: Option[Json], when: Option[Expr])

  object Case {
    implicit val decoder: Decoder[Case] = Decoder.instance { c =>
      for {
        port <- c.get[String]("port")
        equals <- c.downField("equals").focus.fold[Decoder.Result[Option[Json]]](Right(None))(j => Right(Some(j)))
        when <- c.get[Option[Expr]]("when")
        _ <- if (equals.isDefined == when.isDefined) Left(DecodingFailure(s"case '$port' needs equals or when, one of them", c.history)) else Right(())
      } yield Case(port, equals, when)
    }
  }

  final case class Params(value: Option[Expr], cases: List[Case])

  object Params {
    implicit val decoder: Decoder[Params] = Decoder.instance { c =>
      for {
        value <- c.get[Option[Expr]]("value")
        cases <- c.getOrElse[List[Case]]("cases")(Nil)
      } yield Params(value, cases)
    }
  }

  def params(json: Json): Either[String, Params] = json.as[Params].left.map(_.message)

  val descriptor: NodeDescriptor = NodeDescriptor(
    kind = Kind,
    category = "Flow control",
    label = "Switch",
    description = "Goes on through the first case that matches (a value equal to the one of the node, or a condition that is true), or through default.",
    config = ConfigSchema(
      List(
        ConfigSchema.Field("value", DataType.AnyJson, required = false, description = Some("Expression over the state, such as {\"path\": \"order.country\"}, for the cases with equals")),
        ConfigSchema.Field("cases", DataType.AnyJson, default = Some(Json.arr()), description = Some("[{\"port\": \"es\", \"equals\": \"ES\"}, {\"port\": \"big\", \"when\": {\"gt\": [{\"path\": \"order.total\"}, 1000]}}]"))
      )
    ),
    sideEffects = SideEffects.Pure,
    ports = json => params(json).toOption.toList.flatMap(_.cases.map(_.port)).distinct.map(Port(_)) :+ Port(Default),
    reads = json => params(json).toOption.toList.flatMap(p => p.value.toList ++ p.cases.flatMap(_.when)).flatMap(_.paths).distinct.map(StateRead(_, DataType.AnyJson)),
    checkParams = json =>
      params(json) match {
        case Left(problem) => List(problem)
        case Right(p) =>
          val ports = p.cases.map(_.port)
          (if (p.cases.isEmpty) List("give at least one case") else Nil) ++
            ports.diff(ports.distinct).distinct.map(n => s"the port '$n' is in more than one case") ++
            ports.filter(n => n == Default || n == Port.Error || n.trim.isEmpty).map(n => s"'$n' cannot be the port of a case") ++
            (if (p.value.isEmpty && p.cases.exists(_.equals.isDefined)) List("the cases with equals need a value") else Nil)
      }
  )

  def evaluate(input: NodeInput): NodeOutput =
    params(input.params) match {
      case Left(problem) => NodeOutput.failed(s"invalid configuration: $problem")
      case Right(p) =>
        val value = p.value.map(_.eval(input.state))
        val chosen = p.cases.foldLeft[Either[String, Option[String]]](Right(None)) {
          case (found @ (Left(_) | Right(Some(_))), _) => found
          case (_, c) =>
            (c.equals, c.when) match {
              case (Some(expected), _) => value.getOrElse(Left("no value")).map(v => if (v == expected) Some(c.port) else None)
              case (_, Some(cond)) =>
                cond.eval(input.state).flatMap(r => r.asBoolean.toRight(s"the condition of '${c.port}' is not a boolean: ${r.noSpaces}")).map(b => if (b) Some(c.port) else None)
              case _ => Right(None)
            }
        }
        chosen match {
          case Left(problem) => NodeOutput.failed(problem)
          case Right(port)   => NodeOutput.via(port.getOrElse(Default))
        }
    }
}
