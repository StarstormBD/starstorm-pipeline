package starstorm.batch.eval

import org.apache.spark.util.SizeEstimator

/** The error measures of `eval_runs` (contracts.md, ERD §7), one function per [[starstorm.common.model.ErrorMetric]].
  * Every experiment uses these, so "error" means the same thing for all five structures.
  *
  * | metric                | structure       | function                               | better |
  * |-----------------------|-----------------|----------------------------------------|--------|
  * | `relative_error`      | `hll`           | [[relativeError]], mean over windows   | lower  |
  * | `top10_overlap`       | `cms_top10`     | [[topKOverlap]], mean over windows     | higher |
  * | `count_error`         | `cms_star_farm` | [[relativeError]], mean over accounts  | lower  |
  * | `false_positive_rate` | `bloom`         | [[falsePositiveRate]]                  | lower  |
  * | `recall_at_10`        | `lsh`           | [[recallAtK]], mean over queries       | higher |
  */
object Errors {

  /** |approx − exact| / exact, e.g. 0.02 for 2% off. `exact` must be above 0: an item whose exact value is 0
    * (a window with no users, an account with no stars) has no relative error, so leave it out.
    */
  def relativeError(approx: Double, exact: Double): Double = {
    require(exact > 0, s"relative error needs an exact value above 0, was $exact")
    math.abs(approx - exact) / exact
  }

  /** How many of the approximate top `k` are really in the top `k`, from 0 to `k` (10 for `top10_overlap`).
    *
    * @param approx      the approximate top k, best first (only the first `k` distinct names count)
    * @param exactCounts the exact count of every item (at least those in either top k)
    *
    * Ties: when several items share the exact k-th count, more than one top k is correct, so an approximate
    * pick counts when its exact count is at least the k-th highest. With no ties this is
    * |approx top k ∩ exact top k|. With fewer than `k` items, every item is in the top k.
    */
  def topKOverlap(approx: Seq[String], exactCounts: Map[String, Long], k: Int = 10): Int = {
    require(k > 0, s"k must be positive, was $k")
    if (exactCounts.isEmpty) 0
    else {
      val kth = exactCounts.values.toSeq.sorted(Ordering[Long].reverse).take(k).last
      approx.distinct.take(k).count(item => exactCounts.get(item).exists(_ >= kth))
    }
  }

  /** The share of the exact `k` nearest items that the approximate search also returns in its first `k`,
    * from 0 to 1. With fewer than `k` exact items, out of how many there are.
    *
    * @param approx the approximate result, best first
    * @param exact  the exact result (e.g. cosine over all repos), best first; not empty
    */
  def recallAtK(approx: Seq[String], exact: Seq[String], k: Int = 10): Double = {
    require(k > 0, s"k must be positive, was $k")
    val truth = exact.distinct.take(k).toSet
    require(truth.nonEmpty, "recall needs at least one exact item")
    approx.distinct.take(k).count(truth.contains).toDouble / truth.size
  }

  /** False positives / all negatives: of the items that are really absent (exact answer `false`), the share
    * the structure wrongly says are present. Both maps answer the same items.
    */
  def falsePositiveRate(approx: Map[String, Boolean], exact: Map[String, Boolean]): Double = {
    requireSameItems(approx, exact)
    val negatives = exact.collect { case (item, false) => item }
    require(negatives.nonEmpty, "a false-positive rate needs at least one item that is really absent")
    negatives.count(approx(_)).toDouble / negatives.size
  }

  /** Items the structure says are absent but are really present. A Bloom filter must give 0. */
  def falseNegatives(approx: Map[String, Boolean], exact: Map[String, Boolean]): Int = {
    requireSameItems(approx, exact)
    exact.count { case (item, present) => present && !approx(item) }
  }

  /** Nearest-rank percentile of values sorted in increasing order, e.g. `p` = 0.95 for the p95. */
  def percentile(sorted: IndexedSeq[Double], p: Double): Double = {
    require(sorted.nonEmpty, "no values")
    require(p > 0 && p <= 1, s"p must be in (0, 1], was $p")
    sorted(math.max(0, math.ceil(p * sorted.size).toInt - 1))
  }

  private def requireSameItems(approx: Map[String, Boolean], exact: Map[String, Boolean]): Unit =
    require(approx.keySet == exact.keySet, "the approximate and exact answers must cover the same items")
}

/** Memory of objects on the driver. */
object Memory {

  /** Bytes the object takes on the JVM heap, with everything it references (Spark's `SizeEstimator`), e.g. a
    * `CountMinSketch`, a `BloomFilter` or a `HashSet` of logins. Spark's own sketches and Scala collections
    * are both measured the same way, so the two sides of an experiment compare fairly.
    */
  def estimate(obj: AnyRef): Long = SizeEstimator.estimate(obj)
}
