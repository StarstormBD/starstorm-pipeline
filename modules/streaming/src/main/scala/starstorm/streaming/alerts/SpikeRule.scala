package starstorm.streaming.alerts

import org.apache.spark.broadcast.Broadcast

import starstorm.common.config.SpikeConfig
import starstorm.common.model.SpikeRuleName

/** When does a repo's window count as a spike (F4; ERD §3, §6.4)? Chosen by `starstorm.spike.rule` and
  * passed to [[Episodes]] through its constructor, so switching rules is a config change, not a code change.
  *
  * Implementations run inside Spark tasks: they must be serializable and must not hold open connections.
  */
trait SpikeRule extends Serializable {

  /** Stored on each alert as `rule`: a [[SpikeRuleName]]. */
  def name: String

  /** The repo's baseline as stored on its alerts (mean attention per window), or None. */
  def baseline(repo: String): Option[Double]

  /** Whether a window with this attention is a spike for the repo. */
  def isSpike(repo: String, attention: Long): Boolean
}

/** US2 scenarios 1 and 2: a spike is attention ≥ `ratio` × the repo's baseline and ≥ `minScore`; a repo with
  * no baseline (no stars or forks in the 2 baseline days) spikes at ≥ `minScore`.
  *
  * @param baselines each repo's mean attention per window (`baselines.meanAttention`), as a broadcast table
  *                  loaded once at start (ERD §6.4), not a database client
  */
final case class BaselineRule(baselines: Broadcast[Map[String, Double]], ratio: Double, minScore: Long) extends SpikeRule {
  override def name: String = SpikeRuleName.Baseline

  override def baseline(repo: String): Option[Double] = baselines.value.get(repo)

  override def isSpike(repo: String, attention: Long): Boolean =
    attention >= minScore && baseline(repo).forall(b => attention >= ratio * b)
}

/** US2 scenario 3: a spike is attention ≥ `minScore`, the same for every repo. Needs no baselines. */
final case class FixedThresholdRule(minScore: Long) extends SpikeRule {
  override def name: String = SpikeRuleName.Fixed

  override def baseline(repo: String): Option[Double] = None

  override def isSpike(repo: String, attention: Long): Boolean = attention >= minScore
}

object SpikeRule {

  /** The rule `starstorm.spike` asks for. `baselines` is only called for the baseline rule, so the fixed
    * rule runs without a `baselines` collection.
    */
  def fromConfig(spike: SpikeConfig, baselines: => Broadcast[Map[String, Double]]): SpikeRule =
    spike.rule match {
      case SpikeRuleName.Baseline => BaselineRule(baselines, spike.ratio, spike.minScore)
      case SpikeRuleName.Fixed    => FixedThresholdRule(spike.fixedMinScore)
      case other                  => throw new IllegalArgumentException(s"Unknown starstorm.spike.rule: $other")
    }
}
