package xplat.flow.model

/** The path of an HTTP trigger as a template: each segment is literal (`orders`) or a parameter (`{id}`), so
  * `products/{id}/reviews` serves `products/42/reviews` with `id = 42`.
  *
  * When more than one template serves a path, the most specific one wins: comparing segment by segment, the first that differs
  * decides, and a literal beats a parameter. `products/new` beats `products/{id}` for `products/new`. Two templates that only
  * differ in the names of their parameters serve the same paths, so they clash.
  */
final case class HookPath(segments: List[HookPath.Segment]) {

  /** The parameters, by name, if `path` (its segments) is one this template serves. */
  def matches(path: List[String]): Option[Map[String, String]] =
    if (path.length != segments.length) None
    else
      segments.zip(path).foldLeft(Option(Map.empty[String, String])) {
        case (None, _)                                  => None
        case (Some(acc), (HookPath.Literal(s), value)) => if (s == value) Some(acc) else None
        case (Some(acc), (HookPath.Param(n), value))   => if (value.nonEmpty) Some(acc.updated(n, value)) else None
      }

  /** Whether it serves exactly the same paths as `other`. */
  def clashes(other: HookPath): Boolean =
    segments.length == other.segments.length && segments.zip(other.segments).forall {
      case (HookPath.Literal(a), HookPath.Literal(b)) => a == b
      case (HookPath.Param(_), HookPath.Param(_))     => true
      case _                                          => false
    }

  /** The key that orders templates from the most specific: a literal is 0 and a parameter 1, segment by segment. */
  def specificity: List[Int] = segments.map {
    case HookPath.Literal(_) => 0
    case HookPath.Param(_)   => 1
  }

  def params: List[String] = segments.collect { case HookPath.Param(n) => n }
}

object HookPath {

  sealed trait Segment
  final case class Literal(value: String) extends Segment
  final case class Param(name: String) extends Segment

  private val ParamName = "[A-Za-z_][A-Za-z0-9_]*"
  private val WholeParam = s"\\{($ParamName)\\}".r

  /** The segments of a path, without empty ones (the slashes at its ends, or doubled). */
  def split(path: String): List[String] = path.split("/").toList.filter(_.nonEmpty)

  /** The template of `path`, or what is wrong with it. */
  def parse(path: String): Either[List[String], HookPath] = {
    val parsed = split(path).map {
      case WholeParam(name)                           => Right(Param(name))
      case s if s.contains("{") || s.contains("}")    => Left(s"'$s': a parameter takes a whole segment, as {name}, with letters, digits and '_'")
      case s                                          => Right(Literal(s))
    }
    val problems = parsed.collect { case Left(p) => p }
    val names = parsed.collect { case Right(Param(n)) => n }
    val repeated = names.diff(names.distinct).distinct.map(n => s"the parameter '$n' appears more than once")
    if (problems.isEmpty && repeated.isEmpty) Right(HookPath(parsed.collect { case Right(s) => s })) else Left(problems ++ repeated)
  }

  /** The most specific of the templates that serve `path`, with its parameters. */
  def best[A](candidates: List[(A, HookPath)], path: List[String]): Option[(A, Map[String, String])] =
    candidates
      .flatMap { case (a, t) => t.matches(path).map(ps => (a, t, ps)) }
      .sortBy(_._2.specificity)(Ordering.Implicits.seqOrdering[List, Int])
      .headOption
      .map { case (a, _, ps) => (a, ps) }
}
