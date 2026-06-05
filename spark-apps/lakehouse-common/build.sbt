// lakehouse-common is consumed as a library by the four streaming apps, so its
// dependencies are kept at compile scope. Apps will mark Spark/Hadoop as
// "provided" in their own build.sbt to avoid bloating the fat-jar.
name := "lakehouse-common"
