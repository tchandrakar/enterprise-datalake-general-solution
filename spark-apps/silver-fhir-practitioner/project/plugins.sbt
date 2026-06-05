// Build-time plugins for the standalone silver-fhir-practitioner build.
// sbt-assembly : fat-jar packaging for the streaming app.
// (Versions match spark-apps/project/plugins.sbt so the integration phase can
//  fold this module into the parent build without a plugin-version conflict.)
addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.3.0")
