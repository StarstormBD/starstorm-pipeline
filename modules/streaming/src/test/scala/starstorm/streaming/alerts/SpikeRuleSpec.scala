package starstorm.streaming.alerts

import starstorm.common.config.SpikeConfig
import starstorm.common.model.SpikeRuleName
import starstorm.streaming.windows.SparkSuite

/** The two spike rules (US2 scenarios 1-3) and choosing one from config. */
class SpikeRuleSpec extends SparkSuite {

  test("US2 scenario 1: a spike is attention >= 5 x the repo's baseline and >= 10") {
    val rule = Rules.baseline(spark, "a/popular" -> 4.0, "a/quiet" -> 0.1)
    assert(!rule.isSpike("a/popular", 19)) // >= 10 but < 5 x 4
    assert(rule.isSpike("a/popular", 20))
    assert(!rule.isSpike("a/quiet", 9))    // >= 5 x 0.1 but < 10
    assert(rule.isSpike("a/quiet", 10))
    assertEquals(rule.baseline("a/popular"), Some(4.0))
    assertEquals(rule.name, SpikeRuleName.Baseline)
  }

  test("US2 scenario 2: a repo with no baseline spikes at >= 10") {
    val rule = Rules.baseline(spark, "a/popular" -> 4.0)
    assert(!rule.isSpike("a/new", 9))
    assert(rule.isSpike("a/new", 10))
    assertEquals(rule.baseline("a/new"), None)
  }

  test("US2 scenario 3: the fixed rule spikes at >= 20 for every repo and needs no baselines") {
    val rule = FixedThresholdRule(minScore = 20)
    assert(!rule.isSpike("a/new", 19))
    assert(rule.isSpike("a/new", 20))
    assertEquals(rule.baseline("a/new"), None)
    assertEquals(rule.name, SpikeRuleName.Fixed)
  }

  test("starstorm.spike.rule picks the rule; the fixed rule never loads baselines") {
    val config = SpikeConfig(rule = SpikeRuleName.Fixed, ratio = 5.0, minScore = 10, fixedMinScore = 20, closeAfterQuietWindows = 3)
    assertEquals(SpikeRule.fromConfig(config, fail("baselines loaded for the fixed rule")), FixedThresholdRule(20))

    val baselines = spark.sparkContext.broadcast(Map("a/x" -> 1.0))
    SpikeRule.fromConfig(config.copy(rule = SpikeRuleName.Baseline), baselines) match {
      case BaselineRule(b, ratio, min) => assertEquals((b.value, ratio, min), (Map("a/x" -> 1.0), 5.0, 10L))
      case other                       => fail(s"expected the baseline rule, got $other")
    }
    intercept[IllegalArgumentException](SpikeRule.fromConfig(config.copy(rule = "magic"), baselines))
  }
}
