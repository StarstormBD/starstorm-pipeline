package starstorm.batch.eval

import java.time.{Instant, LocalDate}

import starstorm.batch.baselines.SparkSuite
import starstorm.common.model.{ErrorMetric, GhEvent, Structure}

/** The star-farm Count-Min experiment (STA-19) on a small day whose counts are known. */
class StarFarmExperimentSpec extends SparkSuite {

  private def star(repo: String, actor: String, at: String): GhEvent =
    GhEvent(s"$repo-$actor-$at", "WatchEvent", repo, actor, Instant.parse(s"2025-03-12T$at:00Z"))

  /** "farm": 30 repos at 10:01 and 25 at 10:31 (55 in an hour); "late": 30 at 10:01 and 25 at 11:01 (never
    * 50 in one hour); "alice": 2 repos, one starred twice in a window; a fork and a push that don't count.
    */
  private lazy val ctx = {
    import spark.implicits._
    val events = (1 to 30).map(i => star(s"f/r$i", "farm", "10:01")) ++ (31 to 55).map(i => star(s"f/r$i", "farm", "10:31")) ++
      (1 to 30).map(i => star(s"l/r$i", "late", "10:01")) ++ (31 to 55).map(i => star(s"l/r$i", "late", "11:01")) ++
      Seq(star("a/x", "alice", "10:02"), star("a/x", "alice", "10:03"), star("a/y", "alice", "10:20")) ++
      Seq(GhEvent("p1", "PushEvent", "a/x", "alice", Instant.parse("2025-03-12T10:02:00Z")))
    new EvalContext(spark, TestConfig.config, LocalDate.parse("2025-03-12"), events.toDS())
  }

  test("exact: peak stars in an hour per account, one star per (repo, account, window)") {
    assertEquals(StarFarmExperiment.exact(ctx).answer, Map("farm" -> 55L, "late" -> 30L, "alice" -> 2L))
  }

  test("a Count-Min Sketch wide enough for a small day counts exactly; scored as count_error") {
    StarFarmExperiment.settings.foreach { params =>
      val approx = StarFarmExperiment.approx(ctx, params).answer
      val score  = StarFarmExperiment.score(approx, StarFarmExperiment.exact(ctx).answer)
      assertEquals(score.error, 0.0, params.toString)
      assertEquals(score.extraMetrics("exact_farms"), 1.0)
      assertEquals(score.extraMetrics("misclassified"), 0.0)
    }
    assertEquals(StarFarmExperiment.metric, ErrorMetric.CountError)
    assertEquals(StarFarmExperiment.structure, Structure.CmsStarFarm)
  }

  test("over-counts push an account over the line: a false star farm, never a missed one") {
    val exact = Map("farm" -> 55L, "late" -> 30L, "alice" -> 2L)
    val score = StarFarmExperiment.score(Map("farm" -> 55L, "late" -> 51L, "alice" -> 3L), exact)
    assertEqualsDouble(score.error, (0.0 + 21.0 / 30 + 0.5) / 3, 1e-9)
    assertEquals(
      score.extraMetrics.filterKeys(Set("misclassified", "false_farms", "missed_farms", "exact_farms")).toMap,
      Map("misclassified" -> 1.0, "false_farms" -> 1.0, "missed_farms" -> 0.0, "exact_farms" -> 1.0)
    )
  }

  test("memory: both sides measure the busiest hour") {
    assert(StarFarmExperiment.exact(ctx).memoryBytes > 0)
    val small = StarFarmExperiment.approx(ctx, Map("width" -> 500.0, "depth" -> 5.0)).memoryBytes
    val large = StarFarmExperiment.approx(ctx, Map("width" -> 5000.0, "depth" -> 5.0)).memoryBytes
    assert(large > 5 * small, s"$small vs $large")
  }
}
