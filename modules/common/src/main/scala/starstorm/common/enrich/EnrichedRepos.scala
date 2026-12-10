package starstorm.common.enrich

import java.util.Locale

import scala.collection.mutable

import com.mongodb.client.MongoDatabase
import com.mongodb.client.model.{Filters, Projections}
import org.apache.spark.util.sketch.BloomFilter
import org.bson.conversions.Bson

import starstorm.common.config.{EnrichChecker, EnrichConfig}
import starstorm.common.model.EnrichStatus
import starstorm.common.mongo.Collections

/** "Has this repo already been enriched?" The enricher (F6) gets one through its constructor and
  * fetches each repo from GitHub at most once.
  *
  *  - `mightContain(repo) == false`: the repo was certainly not enriched. Fetch it.
  *  - `mightContain(repo) == true`: it probably was. A Bloom filter can wrongly say yes, but never
  *    wrongly no, so confirm with `repos.enrichStatus` before skipping (R6).
  *
  * Call `add` once the repo's status is `fetched` or `not_found`. On startup, build the checker with
  * [[EnrichedRepos.load]], from the repos already in `repos` with one of those statuses, so a restart
  * does not fetch them again. Which implementation is used is chosen by `starstorm.enrich.checker`.
  * Not thread-safe: use it from one thread.
  */

// a trait is the Scala version of an interface, we defined 2 functions that will be implemented in the inheriting classes
trait EnrichedRepos {
  def mightContain(repo: String): Boolean
  def add(repo: String): Unit
}

/** Exact implementation: a hash set of every enriched repo name. Never wrong, but memory grows with
  * the number of repos (`enrich.checker = exact`). Also the exact side of the Bloom filter's accuracy run.
  */

// final means that this class cannot be inherited from, it is the final implementation of the EnrichedRepos trait
final class ExactEnrichedRepos(initial: TraversableOnce[String] = Nil) extends EnrichedRepos {
  private val repos = mutable.HashSet.empty[String] ++= initial

  override def mightContain(repo: String): Boolean = repos.contains(repo)
  override def add(repo: String): Unit = repos += repo

  def size: Int = repos.size

  override def toString: String = s"ExactEnrichedRepos(${repos.size} repos)"
}

/** Bloom filter implementation (STA-22, `enrich.checker = bloom`): Spark's `util.sketch.BloomFilter`,
  * sized for `expectedRepos` names at false-positive rate `fpp`. Its memory is fixed by those two
  * numbers (50,000 and 1%: 479,296 bits, about 59 KB, 7 hash functions), however many repos are added.
  *
  * Past `expectedRepos` names it keeps working, but its false-positive rate rises above `fpp`;
  * [[expectedFpp]] says where it is now. A false positive only costs a `repos.enrichStatus` lookup,
  * never a missed fetch. The key is the repo name as in `repos._id`, as given (no case folding).
  */
final class BloomEnrichedRepos(val expectedRepos: Long, val fpp: Double, initial: TraversableOnce[String] = Nil)
    extends EnrichedRepos {
  require(expectedRepos > 0, s"expectedRepos must be > 0, was $expectedRepos")
  require(fpp > 0 && fpp < 1, s"fpp must be in (0, 1), was $fpp")

  private val filter = BloomFilter.create(expectedRepos, fpp)
  private var adds   = 0L

  initial.foreach(add)

  override def mightContain(repo: String): Boolean = filter.mightContainString(repo)

  override def add(repo: String): Unit = {
    filter.putString(repo)
    adds += 1
  }

  /** Bits in the filter (a multiple of 64). */
  def bitSize: Long = filter.bitSize()

  /** Hash functions per name: Spark's own choice, max(1, round(m / n · ln 2)) with m = its optimal bits. */
  def numHashFunctions: Int = BloomEnrichedRepos.numHashFunctions(expectedRepos, fpp)

  /** Spark's estimate of the current false-positive rate, from the share of bits set (0 when empty). */
  def expectedFpp: Double = filter.expectedFpp()

  /** Calls to `add` so far, repeats included (an upper bound on the distinct names it holds). */
  def added: Long = adds

  override def toString: String =
    "BloomEnrichedRepos(expected %d repos at fpp %s: %,d bits, %d hashes; %,d added, expected fpp now %.4f%%)"
      .formatLocal(Locale.ROOT, expectedRepos, fpp, bitSize, numHashFunctions, adds, expectedFpp * 100)
}

object BloomEnrichedRepos {

  /** Spark's (private) `BloomFilter.optimalNumOfHashFunctions` for `BloomFilter.create(n, fpp)`. */
  def numHashFunctions(expectedRepos: Long, fpp: Double): Int = {
    val bits = BloomFilter.optimalNumOfBits(expectedRepos, fpp)
    math.max(1, math.round(bits.toDouble / expectedRepos * math.log(2)).toInt)
  }
}

object EnrichedRepos {

  /** The checker `config.checker` names, holding `enriched`. */
  def create(config: EnrichConfig, enriched: TraversableOnce[String] = Nil): EnrichedRepos =
    config.checker match {
      case EnrichChecker.Exact => new ExactEnrichedRepos(enriched)
      case EnrichChecker.Bloom => new BloomEnrichedRepos(config.bloomExpectedRepos, config.bloomFpp, enriched)
      case other =>
        throw new IllegalArgumentException(
          s"""starstorm.enrich.checker = "$other", expected one of ${EnrichChecker.All.toSeq.sorted.mkString(", ")}"""
        )
    }

  /** `repos` documents already enriched: `enrichStatus` is `fetched` or `not_found`. A `pending`
    * (description-only) repo is not: it still has to be fetched once it is requested for attention or an alert.
    */
  val Enriched: Bson = Filters.in("enrichStatus", EnrichStatus.Fetched, EnrichStatus.NotFound)

  /** The enricher's checker at startup (R6): `config.checker`, holding every repo of `repos` that is
    * already enriched ([[Enriched]]). The names are streamed from MongoDB (only `_id` is read), so the
    * Bloom filter is built without holding the whole list. `toString` gives a line for the log.
    */
  def load(database: MongoDatabase, config: EnrichConfig): EnrichedRepos = {
    val cursor = database
      .getCollection(Collections.Repos)
      .find(Enriched)
      .projection(Projections.include("_id"))
      .iterator()
    try create(config, new Iterator[String] {
      def hasNext: Boolean = cursor.hasNext
      def next(): String   = cursor.next().getString("_id")
    })
    finally cursor.close()
  }
}
