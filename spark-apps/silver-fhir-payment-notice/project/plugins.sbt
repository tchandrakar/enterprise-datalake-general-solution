// Build-time plugins for the standalone silver-fhir-payment-notice build.
// sbt-assembly : fat-jar packaging for the streaming app.
// sbt-scalafmt : code formatting (kept in lock-step with the parent build).
addSbtPlugin("com.eed3si9n"  % "sbt-assembly" % "2.3.0")
addSbtPlugin("org.scalameta" % "sbt-scalafmt" % "2.5.2")
