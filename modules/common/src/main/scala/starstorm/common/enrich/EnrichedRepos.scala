package starstorm.common.enrich

import scala.collection.mutable

/** "Has this repo already been enriched?" The enricher (F6) gets one through its constructor and
  * fetches each repo from GitHub at most once.
  *
  *  - `mightContain(repo) == false`: the repo was certainly not enriched. Fetch it.
  *  - `mightContain(repo) == true`: it probably was. A Bloom filter can wrongly say yes, but never
  *    wrongly no, so confirm with `repos.enrichStatus` before skipping (R6).
  *
  * Call `add` once the repo's status is `fetched` or `not_found`. On startup, build the checker from
  * the repos already in `repos` with one of those statuses, so a restart does not fetch them again.
  * Which implementation is used is chosen by `starstorm.enrich.checker`.
  * Not thread-safe: use it from one thread.
  */
  
// a trait is the Scala version of an interface, we defined 2 functions that will be implemented in the inheriting classes
trait EnrichedRepos {
  def mightContain(repo: String): Boolean
  def add(repo: String): Unit
}

/** Exact implementation: a hash set of every enriched repo name. Never wrong, but memory grows with
  * the number of repos. Used until BloomEnrichedRepos (STA-22) is ready, and as the exact side of
  * the Bloom filter's accuracy run.
  */

// final means that this class cannot be inherited from, it is the final implementation of the EnrichedRepos trait
final class ExactEnrichedRepos(initial: Iterable[String] = Nil) extends EnrichedRepos {
  private val repos = mutable.HashSet.empty[String] ++= initial

  override def mightContain(repo: String): Boolean = repos.contains(repo)
  override def add(repo: String): Unit = repos += repo

  def size: Int = repos.size
}
