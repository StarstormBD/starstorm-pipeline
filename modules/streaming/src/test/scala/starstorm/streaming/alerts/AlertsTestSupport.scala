package starstorm.streaming.alerts

import java.time.Instant

import org.apache.spark.sql.SparkSession

import starstorm.common.model.{Attention, RepoWindow}

/** Short builders for Q1's window rows. Times are "HH:MM" on 12 March 2025; windows are 5 minutes. */
object Rw {
  def at(hm: String): Instant = Instant.parse(s"2025-03-12T$hm:00Z")

  /** The row of `repo` in the window starting at `hm`, with `attention` stars and no forks. */
  def apply(repo: String, hm: String, attention: Long): RepoWindow =
    RepoWindow(repo, at(hm), at(hm).plusSeconds(300), Map("WatchEvent" -> attention), attention, 0, Attention.score(attention, 0))
}

object Rules {

  /** The baseline rule as configured (5 x baseline and >= 10), over the given baselines. */
  def baseline(spark: SparkSession, baselines: (String, Double)*): BaselineRule =
    BaselineRule(spark.sparkContext.broadcast(baselines.toMap), ratio = 5.0, minScore = 10)
}
