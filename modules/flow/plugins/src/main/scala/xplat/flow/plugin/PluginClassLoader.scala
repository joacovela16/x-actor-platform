package xplat.flow.plugin

import java.net.{URL, URLClassLoader}

/** The class loader of one plugin: child-first, so a plugin can bring its own version of any library, except for:
  *   - the packages of the API and what it exposes (Scala, cats, cats-effect, circe, the containers of `xplat.di`), which always
  *     come from the server so that the types of both sides are the same classes;
  *   - the packages that the plugins it requires export ([[PluginClassLoader.Export]]), which come from those plugins, so the keys
  *     and the types of the services they publish are the same classes here as there.
  */
final class PluginClassLoader(name: String, urls: Array[URL], parent: ClassLoader, required: List[PluginClassLoader.Export] = Nil)
    extends URLClassLoader(s"flow-plugin-$name", urls, parent) {

  private def parentFirst(className: String): Boolean = PluginClassLoader.Shared.exists(className.startsWith)

  private def fromRequired(className: String): Option[Class[_]] =
    required.find(_.packages.exists(className.startsWith)).map(_.loader.loadClass(className))

  override protected def loadClass(className: String, resolve: Boolean): Class[_] =
    getClassLoadingLock(className).synchronized {
      val c = Option(findLoadedClass(className)).orElse(fromRequired(className)).getOrElse {
        if (parentFirst(className)) super.loadClass(className, false)
        else
          try findClass(className)
          catch { case _: ClassNotFoundException => super.loadClass(className, false) }
      }
      if (resolve) resolveClass(c)
      c
    }

  override def getResource(resource: String): URL = Option(findResource(resource)).getOrElse(super.getResource(resource))
}

object PluginClassLoader {

  /** What a plugin that is required lends: its class loader, for the packages it exports. */
  final case class Export(plugin: String, packages: List[String], loader: ClassLoader)

  /** Packages that always come from the server. */
  val Shared: List[String] = List(
    "java.",
    "javax.",
    "jdk.",
    "sun.",
    "scala.",
    "cats.",
    "fs2.",
    "io.circe.",
    "org.typelevel.",
    "org.slf4j.",
    "xplat.di.",
    "xplat.flow.model.",
    "xplat.flow.nodes.",
    "xplat.flow.plugin."
  )
}
