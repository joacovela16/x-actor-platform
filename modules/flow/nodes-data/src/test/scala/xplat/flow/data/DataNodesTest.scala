package xplat.flow.data

import cats.Id
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import xplat.flow.model._
import xplat.flow.nodes.Connections

class DataNodesTest extends AnyFreeSpec with Matchers {

  private def json(text: String): Json = parse(text).fold(e => throw e, j => j)
  private def input(params: String, state: String = "{}") = NodeInput(json(params), json(state))

  private val keys: Connections[Id] = name => Some(Connections.Resolved(name, "secret", Json.obj(), Map("token" -> "s3cret"))).filter(_ => name == "key")

  "JSON Schema" - {
    val schema = JsonSchema(json("""{
      "type": "object", "required": ["id", "lines"], "additionalProperties": false,
      "properties": {
        "id": {"type": "integer", "minimum": 1},
        "email": {"type": "string", "format": "email"},
        "lines": {"type": "array", "minItems": 1, "items": {"$ref": "#/$defs/line"}}
      },
      "$defs": {"line": {"type": "object", "required": ["qty"], "properties": {"qty": {"type": "number", "exclusiveMinimum": 0}}}}
    }""")).toOption.get

    "accepts a value that follows it" in {
      schema.validate(json("""{"id": 3, "email": "a@b.co", "lines": [{"qty": 2}]}""")) shouldBe empty
    }
    "says every problem with its path" in {
      schema.validate(json("""{"id": 0, "email": "nope", "lines": [{"qty": 0}, {}], "x": 1}""")).map(_.path).toSet shouldBe
        Set("/id", "/email", "/lines/0/qty", "/lines/1", "/x")
      schema.validate(json("""{"id": 1.5}""")).map(_.message) should contain allOf ("'lines' is required", "must be integer, not number")
    }
    "anyOf, oneOf, not, enum" in {
      val s = JsonSchema(json("""{"anyOf": [{"type": "string"}, {"enum": [1, 2]}], "not": {"const": "x"}}""")).toOption.get
      s.validate(json("\"a\"")) shouldBe empty
      s.validate(json("2")) shouldBe empty
      s.validate(json("3")) should not be empty
      s.validate(json("\"x\"")) should not be empty
    }
  }

  "data.validate goes through valid or invalid" in {
    val p = """{"path": "body", "schema": {"type": "object", "required": ["id"]}}"""
    new ValidateNode[Id].run(input(p, """{"body": {"id": 1}}""")).port shouldBe ValidateNode.Valid
    val bad = new ValidateNode[Id].run(input(p, """{"body": {}}"""))
    bad.port shouldBe ValidateNode.Invalid
    bad.values(ValidateNode.Problems) shouldBe json("""[{"path": "", "message": "'id' is required"}]""")
    ValidateNode.descriptor.checkParams(json("""{"schema": 5}""")) should not be empty
  }

  "CSV" - {
    "reads quotes, delimiters and line breaks inside fields" in {
      Csv.parse("name,note\r\nana,\"a, \"\"b\"\"\nc\"\n\nluis,\n") shouldBe Right(json("""[{"name":"ana","note":"a, \"b\"\nc"},{"name":"luis","note":""}]"""))
      Csv.parse("a;b\n1;2", ';', header = false) shouldBe Right(json("""[["a","b"],["1","2"]]"""))
      Csv.parse("\"open") shouldBe a[Left[_, _]]
    }
    "writes what it reads" in {
      val rows = json("""[{"name":"ana","note":"a, \"b\""},{"name":"luis","n":2}]""")
      Csv.format(rows) shouldBe Right("name,note,n\nana,\"a, \"\"b\"\"\",\nluis,,2\n")
      Csv.parse(Csv.format(rows).toOption.get).map(_.asArray.get.head) shouldBe Right(json("""{"name":"ana","note":"a, \"b\"","n":""}"""))
    }
  }

  "XML goes to JSON and back, and refuses DTDs" in {
    val parsed = Xml.parse("""<order id="7"><line>a</line><line>b</line><note lang="es">hola</note></order>""")
    parsed shouldBe Right(json("""{"order":{"@id":"7","line":["a","b"],"note":{"@lang":"es","#text":"hola"}}}"""))
    Xml.format(parsed.toOption.get).flatMap(Xml.parse) shouldBe parsed
    Xml.parse("""<?xml version="1.0"?><!DOCTYPE x [<!ENTITY e SYSTEM "file:///etc/passwd">]><x>&e;</x>""") shouldBe a[Left[_, _]]
  }

  "YAML goes to JSON and back" in {
    val parsed = Yaml.parse("a: 1\nb:\n  - x\n  - true\nc: null\n")
    parsed shouldBe Right(json("""{"a":1,"b":["x",true],"c":null}"""))
    Yaml.parse(Yaml.format(parsed.toOption.get)) shouldBe parsed
    Yaml.parse("!!javax.script.ScriptEngineManager []") shouldBe a[Left[_, _]]
  }

  "data.parse and data.format" in {
    new ParseNode[Id].run(input("""{"from":"t","format":"csv"}""", """{"t":"a,b\n1,2"}""")).values(ParseNode.Value) shouldBe json("""[{"a":"1","b":"2"}]""")
    new ParseNode[Id].run(input("""{"from":"t","format":"json"}""", """{"t":"{bad"}""")).failed shouldBe true
    new FormatNode[Id].run(input("""{"from":"v","format":"yaml"}""", """{"v":{"a":1}}""")).values(FormatNode.Text) shouldBe Json.fromString("a: 1\n")
  }

  "crypto" - {
    "hash" in {
      new HashNode[Id].run(input("""{"value":"${state.s}"}""", """{"s":"abc"}""")).values(HashNode.Hash) shouldBe
        Json.fromString("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
    }
    "hmac signs, and checks a signature with a prefix" in {
      val signed = new HmacNode[Id](keys).run(input("""{"connection":"key","value":"${state.body}"}""", """{"body":"hello"}"""))
      val sig = signed.values(HmacNode.Signature).asString.get
      signed.port shouldBe Port.Out
      val check = (expected: String) => new HmacNode[Id](keys).run(input("""{"connection":"key","value":"${state.body}","expected":"${state.sig}"}""", s"""{"body":"hello","sig":"$expected"}""")).port
      check(s"sha256=$sig") shouldBe HmacNode.Valid
      check(sig.reverse) shouldBe HmacNode.Invalid
      new HmacNode[Id](keys).run(input("""{"connection":"nope","value":"x"}""")).failed shouldBe true
    }
    "encrypt and decrypt" in {
      val enc = new CipherNode[Id](keys, encrypting = true).run(input("""{"connection":"key","from":"v"}""", """{"v":{"card":"4242"}}""")).values(CipherNode.Encrypted)
      enc.asString.get should not include "4242"
      new CipherNode[Id](keys, encrypting = false).run(NodeInput(json("""{"connection":"key","from":"e"}"""), Json.obj("e" -> enc))).values(CipherNode.Decrypted) shouldBe json("""{"card":"4242"}""")
      val tampered = Json.fromString(enc.asString.get.dropRight(4) + "AAAA")
      new CipherNode[Id](keys, encrypting = false).run(NodeInput(json("""{"connection":"key","from":"e"}"""), Json.obj("e" -> tampered))).failed shouldBe true
    }
    "uuid" in {
      new UuidNode[IO].run(input("{}")).unsafeRunSync().values(UuidNode.Uuid).asString.get should fullyMatch regex "[0-9a-f-]{36}"
    }
  }
}
