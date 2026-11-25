package xplat.flow.nodes

import cats.effect.Concurrent
import cats.effect.syntax.all._
import cats.syntax.all._
import io.circe.Json
import xplat.flow.model._

/** Runs a flow once for each item of a list of the state, up to `concurrency` at a time, and writes what each run exposed, in the
  * order of the list (`results`). The item goes to the input `itemInput` of the flow and its position to `indexInput`, if given;
  * `inputs` fills the others from the state, the same for every run. If a run fails the node fails, unless `continueOnError`:
  * then the failed ones are `{"error": ...}` in `results` and go on.
  */
final class ForEachRunner[F[_]](runner: FlowRunner[F])(implicit F: Concurrent[F]) extends NodeType[F] {

  val descriptor: NodeDescriptor = ForEachNode.descriptor

  def run(input: NodeInput): F[NodeOutput] =
    input.params.as[ForEachNode.Params] match {
      case Left(error) => F.pure(NodeOutput.failed(s"invalid configuration: ${error.message}"))
      case Right(p) =>
        val items = p.items.get(input.state).map(v => v.asArray.toRight(s"'${p.items}' is not a list")).getOrElse(Left(s"'${p.items}' is not in the state"))
        (items, FlowRunner.collect(input.state, p.inputs)) match {
          case (Left(problem), _) => F.pure(NodeOutput.failed(problem))
          case (_, Left(problem)) => F.pure(NodeOutput.failed(problem))
          case (Right(list), Right(shared)) =>
            list.zipWithIndex.toList
              .parTraverseN(math.max(1, p.concurrency)) { case (item, i) =>
                val inputs = shared + (p.itemInput -> item) ++ p.indexInput.map(_ -> Json.fromInt(i))
                runner.run(p.flowId, p.revision, inputs, wait = true, FlowRunner.Caller(input.instanceId, s"${input.nodeId}#$i"))
              }
              .map { results =>
                val failed = results.zipWithIndex.collect { case (FlowRunner.Failed(reason, _), i) => s"item $i: $reason" }
                val values = results.map {
                  case FlowRunner.Finished(outputs, _) => Json.fromFields(outputs)
                  case FlowRunner.Failed(reason, _)    => Json.obj("error" -> Json.fromString(reason))
                }
                val children = results.flatMap {
                  case FlowRunner.Finished(_, c) => c
                  case FlowRunner.Failed(_, c)   => c
                }
                val info = Map("children" -> Json.fromValues(children.map(Json.fromString)), "failed" -> Json.fromInt(failed.size))
                if (failed.nonEmpty && !p.continueOnError) NodeOutput.failed(s"${failed.size} of ${results.size} runs failed: ${failed.take(3).mkString("; ")}").copy(info = info)
                else NodeOutput.ok(Map(ForEachNode.Results -> Json.fromValues(values))).copy(info = info)
              }
        }
    }
}
