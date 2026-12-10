package starstorm.batch.eval

import org.apache.spark.sql.functions.{col, min}

import starstorm.common.enrich.{BloomEnrichedRepos, EnrichedRepos, ExactEnrichedRepos}
import starstorm.common.model.Structure

/** Accuracy of the enricher's "already enriched?" Bloom filter (STA-22; FR-008, SC-003, ERD §7):
  * [[BloomEnrichedRepos]] against [[ExactEnrichedRepos]], the two classes the enricher uses. Registered as
  * the [[BloomExperiment]] object: n = 50,000 (`enrich.bloomExpectedRepos`) at fpp 5%, 1% (`enrich.bloomFpp`)
  * and 0.1%.
  *
  * The filter is filled to its design load with real repo names: the day's distinct repos in the order
  * they first appear (time of their first event, then name). The first `n` are the members, as if the
  * enricher had fetched them; every repo of the day is then asked about, so the others are known absent.
  * The real load is far lower (on 12 March the enricher fetches under 1,000 repos), so this measures the
  * worst case the configured size allows. `false_positive_rate` = absent repos the filter says it has,
  * out of all absent repos. Extra metrics: `false_negatives` (must be 0), `negatives`, `members`, and the
  * filter's `bits`, `hashes` and `expected_fpp` (Spark's estimate from the bits set).
  *
  * Time, both sides: building the checker from the members and asking about every repo of the day.
  * Collecting the names from Spark is shared and done once in [[prepare]], so it isn't counted.
  * Memory, both sides: the checker object filled with the members ([[Memory.estimate]]): the filter's bit
  * array against the hash set of names.
  *
  * @param n    members, the same for every setting: the exact side is computed once and holds them too
  * @param fpps the false-positive rates the filter is sized for, one setting each
  */
class BloomExperiment(val n: Int, fpps: Seq[Double]) extends Experiment {
  require(n > 0, s"n must be > 0, was $n")

  type Answer = BloomAnswer

  val structure: String = Structure.Bloom

  val settings: Seq[Map[String, Double]] = fpps.map(p => Map("n" -> n.toDouble, "fpp" -> p))

  /** Collects the day's distinct repos, in the order they first appear (not timed). */
  override def prepare(ctx: EvalContext): Unit = { repos(ctx); () }

  def exact(ctx: EvalContext): Measured[Answer] = {
    val all     = repos(ctx)
    val checker = new ExactEnrichedRepos(all.iterator.take(n))
    Measured(ask(checker, all, Map.empty), Memory.estimate(checker))
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    require(params("n") == n.toDouble, s"every setting has n = $n (the exact side holds that many), was ${params("n")}")
    val all     = repos(ctx)
    val checker = new BloomEnrichedRepos(n.toLong, params("fpp"), all.iterator.take(n))
    val info = Map(
      "bits"         -> checker.bitSize.toDouble,
      "hashes"       -> checker.numHashFunctions.toDouble,
      "expected_fpp" -> checker.expectedFpp
    )
    Measured(ask(checker, all, info), Memory.estimate(checker))
  }

  def score(approx: Answer, exact: Answer): Score = {
    require(approx.probes.sameElements(exact.probes), "both sides must answer the same repos in the same order")
    val (a, e)  = (approx.asMap, exact.asMap)
    val members = exact.says.count(identity)
    Score(
      error = Errors.falsePositiveRate(a, e),
      extraMetrics = approx.info ++ Map(
        "false_negatives" -> Errors.falseNegatives(a, e).toDouble,
        "negatives"       -> (exact.probes.length - members).toDouble,
        "members"         -> members.toDouble
      )
    )
  }

  /** The day's distinct repos, ordered by their first event's time, then name. Collected once per
    * context and kept with it; the day must have more than `n`, so some are known absent.
    */
  def repos(ctx: EvalContext): Array[String] = {
    val all = ctx.memo("bloom.repos") {
      import ctx.spark.implicits._
      ctx.events
        .groupBy("repo")
        .agg(min(col("createdAt")).as("first"))
        .orderBy(col("first"), col("repo"))
        .select("repo")
        .as[String]
        .collect()
    }
    require(all.length > n, s"the day has ${all.length} distinct repos; a filter for n = $n needs more, so some are known absent")
    all
  }

  private def ask(checker: EnrichedRepos, all: Array[String], info: Map[String, Double]): Answer =
    new BloomAnswer(all, all.map(checker.mightContain), info)
}

/** n = 50,000 (`enrich.bloomExpectedRepos`, ERD §7) at fpp 5%, 1% (`enrich.bloomFpp`) and 0.1%. */
object BloomExperiment extends BloomExperiment(50000, Seq(0.05, 0.01, 0.001))

/** One side's answers: for every repo of the day (`probes`), whether the checker says it was enriched
  * (`says`, same order). `info`: facts about the structure that answered, kept as extra metrics (empty for
  * the exact side). Arrays, so building the answer costs little next to the checker itself.
  */
final class BloomAnswer(val probes: Array[String], val says: Array[Boolean], val info: Map[String, Double]) {
  def asMap: Map[String, Boolean] = probes.iterator.zip(says.iterator).toMap
}
