// Build-time plugins for the spark-apps multi-project build.
// sbt-assembly  : fat-jar packaging for the streaming apps
// sbt-scalafmt  : code formatting (./sbt scalafmtAll / scalafmtCheckAll)
// sbt-buildinfo : optional - bake git sha / build ts into a generated object

addSbtPlugin("com.eed3si9n"   % "sbt-assembly"  % "2.3.0")
addSbtPlugin("org.scalameta"  % "sbt-scalafmt"  % "2.5.2")
addSbtPlugin("com.eed3si9n"   % "sbt-buildinfo" % "0.12.0")
