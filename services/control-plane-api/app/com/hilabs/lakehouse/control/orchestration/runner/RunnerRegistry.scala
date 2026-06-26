package com.hilabs.lakehouse.control.orchestration.runner

import jakarta.inject.{Inject, Singleton}

/**
 * The runner registry (docs/04 §1.1, §8.5): a single dispatch table keyed by
 * component `kind`. Built from the set of bound [[ComponentRunner]]s (a Guice
 * `Multibinder` / `@Provides` set in `Module.scala`), so runners self-register
 * — adding an execution backend is one binding, never an edit here. Open for
 * extension, no `switch`.
 */
@Singleton
class RunnerRegistry @Inject() (runners: java.util.Set[ComponentRunner]):
  import scala.jdk.CollectionConverters.*

  private val byKind: Map[String, ComponentRunner] =
    runners.asScala.flatMap(r => r.kinds.map(_ -> r)).toMap

  def forKind(kind: String): Option[ComponentRunner] = byKind.get(kind)

  def kinds: Set[String] = byKind.keySet
