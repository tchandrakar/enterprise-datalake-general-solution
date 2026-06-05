// =============================================================================
// bronze-ingestor (per-module overrides)
//
// The bulk of the build configuration is declared in the parent
// `spark-apps/build.sbt` (project name, scala version, dependsOn,
// libraryDependencies, assembly merge strategy, main class). This file is the
// designated place for module-only knobs:
//
//   * bake the git short SHA into a generated `BuildInfo` object so logs print
//     the exact jar version
//   * keep the per-module sbt-buildinfo plugin enabled
//
// Anything here that contradicts the parent will be evaluated last and win,
// so use sparingly.
// =============================================================================

enablePlugins(BuildInfoPlugin)

buildInfoPackage := "com.hilabs.lakehouse.bronze"
buildInfoObject  := "BronzeBuildInfo"

buildInfoKeys := Seq[BuildInfoKey](
  name,
  version,
  scalaVersion,
  sbtVersion,
  BuildInfoKey.action("buildTime") { java.time.Instant.now.toString },
  BuildInfoKey.action("gitSha") {
    scala.util.Try {
      import scala.sys.process._
      "git rev-parse --short HEAD".!!.trim
    }.getOrElse("unknown")
  }
)
