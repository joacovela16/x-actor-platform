package xplat.flow.http

import xplat.flow.model.HookPath

import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers

class HookPathTest extends AnyFreeSpec with Matchers {

  private def t(path: String): HookPath = HookPath.parse(path).toOption.get

  "a template serves the paths of its length, with its parameters" in {
    t("products/{id}/reviews").matches(List("products", "42", "reviews")) shouldBe Some(Map("id" -> "42"))
    t("products/{id}").matches(List("products")) shouldBe None
    t("products/{id}").matches(List("orders", "1")) shouldBe None
    t("orders").matches(List("orders")) shouldBe Some(Map.empty)
  }

  "a parameter takes a whole segment and appears once" in {
    HookPath.parse("products/id{x}").isLeft shouldBe true
    HookPath.parse("a/{x}/{x}").isLeft shouldBe true
    HookPath.parse("a/{1x}").isLeft shouldBe true
    HookPath.parse("/a/{x}/").map(_.params) shouldBe Right(List("x"))
  }

  "the most specific template wins: a literal beats a parameter, the first segment that differs decides" in {
    val all = List("by-id" -> t("products/{id}"), "new" -> t("products/new"), "any" -> t("{kind}/{id}"))
    HookPath.best(all, List("products", "new")) shouldBe Some("new" -> Map.empty)
    HookPath.best(all, List("products", "7")) shouldBe Some("by-id" -> Map("id" -> "7"))
    HookPath.best(all, List("orders", "7")) shouldBe Some("any" -> Map("kind" -> "orders", "id" -> "7"))
    HookPath.best(all, List("orders")) shouldBe None
  }

  "templates that differ only in the names of their parameters clash" in {
    t("products/{id}").clashes(t("products/{sku}")) shouldBe true
    t("products/{id}").clashes(t("products/new")) shouldBe false
    t("products").clashes(t("products/{id}")) shouldBe false
  }

  "a prefix of the hooks cannot take the server's routes" in {
    HookRoutes.prefixProblems("rest/v1") shouldBe Nil
    HookRoutes.prefixProblems("api/v1") should not be empty
    HookRoutes.prefixProblems("/") should not be empty
    HookRoutes.prefixProblems("a b") should not be empty
  }
}
