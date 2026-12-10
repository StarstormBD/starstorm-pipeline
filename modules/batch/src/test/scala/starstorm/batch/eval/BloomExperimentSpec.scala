package starstorm.batch.eval

import java.time.LocalDate

import starstorm.batch.baselines.{Ev, SparkSuite}
import starstorm.common.model.{ErrorMetric, Structure}
import starstorm.common.mongo.Ids

import Ev._

/** The Bloom filter experiment (STA-22) on a small day whose repos are known. */
class BloomExperimentSpec extends SparkSuite {

  /** Repos by first appearance: a/two and c/one at 10:00 (name order), b/three 10:05, d/four 11:00
    * (its later events don't move it), e/five 12:00. A bot's repo and the day before are cleaned away.
    */
  private lazy val ctx = {
    import spark.implicits._
    val events = Seq(
      push("1", "c/one", "alice", "2025-03-12T10:00:00"),
      star("2", "a/two", "bob", "2025-03-12T10:00:00"),
      fork("3", "b/three", "carol", "2025-03-12T10:05:00"),
      push("4", "d/four", "dave", "2025-03-12T11:00:00"),
      push("5", "d/four", "erin", "2025-03-12T13:00:00"),
      star("6", "e/five", "frank", "2025-03-12T12:00:00"),
      push("7", "z/bot", "dependabot[bot]", "2025-03-12T08:00:00"),
      push("8", "y/old", "alice", "2025-03-11T23:00:00")
    )
    new EvalContext(spark, TestConfig.config, LocalDate.parse("2025-03-12"), events.toDS())
  }

  private val small = new BloomExperiment(2, Seq(0.05, 0.01, 0.001))

  test("the day's distinct repos in the order they first appear, collected once by prepare") {
    small.prepare(ctx)
    val repos = small.repos(ctx)
    assertEquals(repos.toSeq, Seq("a/two", "c/one", "b/three", "d/four", "e/five"))
    assert(small.repos(ctx) eq repos, "kept with the context, not collected again")
  }

  test("exact: the first n repos are members, the rest known absent") {
    val exact = small.exact(ctx).answer
    assertEquals(exact.asMap, Map("a/two" -> true, "c/one" -> true, "b/three" -> false, "d/four" -> false, "e/five" -> false))
  }

  test("approx: no false negatives; scored as false_positive_rate with the filter's facts") {
    val exact = small.exact(ctx)
    small.settings.foreach { params =>
      val approx = small.approx(ctx, params)
      val score  = small.score(approx.answer, exact.answer)
      assertEquals(score.extraMetrics("false_negatives"), 0.0, params.toString)
      assertEquals(score.extraMetrics("members"), 2.0)
      assertEquals(score.extraMetrics("negatives"), 3.0)
      assert(Set("bits", "hashes", "expected_fpp").subsetOf(score.extraMetrics.keySet), score.extraMetrics.toString)
      assert(score.error >= 0 && score.error <= 1)
      assert(approx.memoryBytes > 0 && exact.memoryBytes > 0)
    }
    assertEquals(small.metric, ErrorMetric.FalsePositiveRate)
  }

  test("score: a filter saying yes to 1 of 3 absent repos has a false-positive rate of 1/3") {
    val probes = Array("a", "b", "c", "d")
    val exact  = new BloomAnswer(probes, Array(true, false, false, false), Map.empty)
    val approx = new BloomAnswer(probes, Array(true, true, false, false), Map("bits" -> 64.0))
    val score  = small.score(approx, exact)
    assertEqualsDouble(score.error, 1.0 / 3, 1e-12)
    assertEquals(score.extraMetrics, Map("bits" -> 64.0, "false_negatives" -> 0.0, "negatives" -> 3.0, "members" -> 1.0))
    intercept[IllegalArgumentException](small.score(new BloomAnswer(probes.reverse, approx.says, Map.empty), exact))
  }

  test("a day with no more repos than n, or a setting with another n, is refused") {
    intercept[IllegalArgumentException](new BloomExperiment(5, Seq(0.01)).exact(ctx))
    intercept[IllegalArgumentException](small.approx(ctx, Map("n" -> 3.0, "fpp" -> 0.01)))
  }

  test("the registered experiment: n = 50,000 at fpp 5%, 1% and 0.1%, one eval_runs id each") {
    assert(Experiments.All.contains(BloomExperiment))
    assertEquals(BloomExperiment.structure, Structure.Bloom)
    assertEquals(
      BloomExperiment.settings.map(Ids.evalRun(Structure.Bloom, "2025-03-12", _)),
      Seq("bloom|2025-03-12|fpp=0.05,n=50000.0", "bloom|2025-03-12|fpp=0.01,n=50000.0", "bloom|2025-03-12|fpp=0.001,n=50000.0")
    )
    assertEquals(Experiment.problems(BloomExperiment), Nil)
  }
}
