package xplat.flow.data

import io.circe.{Json, JsonObject}
import org.w3c.dom.{Element, Node}

import java.io.{StringReader, StringWriter}
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import javax.xml.transform.dom.DOMSource
import javax.xml.transform.stream.StreamResult
import javax.xml.transform.{OutputKeys, TransformerFactory}
import scala.util.Try

/** XML as JSON, the usual way: `<order id="7"><line>a</line><line>b</line></order>` is
  * `{"order": {"@id": "7", "line": ["a", "b"]}}`. Attributes take `@`; an element with only text is the text; text next to
  * children or attributes goes in `#text`; repeated children are a list. DTDs and external entities are refused (XXE).
  */
object Xml {

  val Attr: String = "@"
  val Text: String = "#text"

  def parse(text: String): Either[String, Json] =
    Try {
      val f = DocumentBuilderFactory.newInstance()
      f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
      f.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true)
      f.setXIncludeAware(false)
      f.setExpandEntityReferences(false)
      f.setNamespaceAware(false)
      val doc = f.newDocumentBuilder().parse(new org.xml.sax.InputSource(new StringReader(text)))
      val root = doc.getDocumentElement
      Json.obj(root.getTagName -> element(root))
    }.toEither.left.map(e => s"the text is not XML: ${e.getMessage}")

  private def element(e: Element): Json = {
    val attrs = (0 until e.getAttributes.getLength).map(e.getAttributes.item).map(a => s"$Attr${a.getNodeName}" -> Json.fromString(a.getNodeValue)).toList
    val nodes = (0 until e.getChildNodes.getLength).map(e.getChildNodes.item).toList
    val children = nodes.collect { case c: Element => c }
    val text = nodes.filter(n => n.getNodeType == Node.TEXT_NODE || n.getNodeType == Node.CDATA_SECTION_NODE).map(_.getNodeValue).mkString.trim
    if (attrs.isEmpty && children.isEmpty) Json.fromString(text)
    else {
      val grouped = children.groupBy(_.getTagName)
      val order = children.map(_.getTagName).distinct
      val fields = order.map { name =>
        grouped(name) match {
          case List(one) => name -> element(one)
          case many      => name -> Json.fromValues(many.map(element))
        }
      }
      Json.fromFields(attrs ++ fields ++ (if (text.nonEmpty) List(Text -> Json.fromString(text)) else Nil))
    }
  }

  /** The inverse: an object with one field, the root. */
  def format(value: Json, pretty: Boolean = false): Either[String, String] =
    value.asObject.filter(_.size == 1).toRight("XML needs an object with one field, the root element, such as {\"order\": {...}}").flatMap { o =>
      Try {
        val doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument()
        val (name, body) = o.toList.head
        doc.appendChild(build(doc, name, body))
        val t = TransformerFactory.newInstance().newTransformer()
        t.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "no")
        if (pretty) t.setOutputProperty(OutputKeys.INDENT, "yes")
        val out = new StringWriter
        t.transform(new DOMSource(doc), new StreamResult(out))
        out.toString
      }.toEither.left.map(e => s"it cannot be XML: ${e.getMessage}")
    }

  private def build(doc: org.w3c.dom.Document, name: String, value: Json): Element = {
    val e = doc.createElement(name)
    value.asObject match {
      case Some(o) => fill(doc, e, o)
      case None    => if (!value.isNull) e.setTextContent(Csv.field(value))
    }
    e
  }

  private def fill(doc: org.w3c.dom.Document, e: Element, o: JsonObject): Unit =
    o.toList.foreach {
      case (k, v) if k == Text            => e.appendChild(doc.createTextNode(Csv.field(v)))
      case (k, v) if k.startsWith(Attr)   => e.setAttribute(k.drop(1), Csv.field(v))
      case (k, v) if v.isArray            => v.asArray.get.foreach(item => e.appendChild(build(doc, k, item)))
      case (k, v)                         => e.appendChild(build(doc, k, v))
    }
}
