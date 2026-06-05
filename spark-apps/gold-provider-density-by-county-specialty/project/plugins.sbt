// Build-time plugins for the standalone gold-provider-density-by-county-specialty build.
// sbt-assembly: fat-jar packaging for the streaming app (matches the parent
// spark-apps build so the produced jar is identical once this module is folded
// into the monorepo aggregate).

addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.3.0")
