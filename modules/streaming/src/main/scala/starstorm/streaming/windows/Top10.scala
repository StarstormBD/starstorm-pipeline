package starstorm.streaming.windows

import scala.collection.mutable

import org.apache.spark.util.sketch.CountMinSketch

import starstorm.common.model.RepoScore

/** The top 10 repos of one window by attention (F3, STA-16), exactly and with a Count-Min Sketch plus a
  * top-k heap. Plain Scala over one window's (repo, attention) pairs, so Q1 ([[WindowsSink]]) and the
  * accuracy run (`CmsTop10Experiment`) use the same code.
  *
  * Order: highest attention first; equal attention by repo name, so the result doesn't depend on the order
  * Spark hands the rows over.
  */
object Top10 {

  val K = 10

  /** Seed of every sketch, so two runs over the same window give the same answer. */
  val Seed = 42

  private val byScore: Ordering[RepoScore] = Ordering.by((s: RepoScore) => (-s.attention, s.repo))

  /** The exact top 10 of the repos with attention > 0. Fewer than 10 such repos: only those. None: empty
    * (a "no activity" window).
    */
  def exact(scores: Iterable[RepoScore]): Seq[RepoScore] =
    scores.filter(_.attention > 0).toVector.sorted(byScore).take(K)

  /** Every repo whose exact attention reaches the 10th highest: the top 10 plus any repo tied with the 10th.
    * The accuracy run scores against this, since with a tie more than one top 10 is right.
    */
  def exactWithTies(scores: Iterable[RepoScore]): Seq[RepoScore] = {
    val sorted = scores.filter(_.attention > 0).toVector.sorted(byScore)
    if (sorted.size <= K) sorted else sorted.takeWhile(_.attention >= sorted(K - 1).attention)
  }

  /** Count-Min Sketch width for ε, as in Cormode and Muthukrishnan: ⌈e / ε⌉ (ε = 0.001 gives 2,719). */
  def width(epsilon: Double): Int = math.ceil(math.E / epsilon).toInt

  /** Count-Min Sketch depth for δ: ⌈ln(1 / δ)⌉ (δ = 0.01 gives 5). */
  def depth(delta: Double): Int = math.ceil(math.log(1 / delta)).toInt

  /** An empty sketch `width` counters wide and `depth` rows deep (each counter a 64-bit long). With
    * width = ⌈e / ε⌉ and depth = ⌈ln(1 / δ)⌉, each estimate is at least the true count and, with
    * probability 1 − δ, at most ε × (the window's total attention) above it.
    */
  def sketch(width: Int, depth: Int): CountMinSketch = CountMinSketch.create(depth, width, Seed)

  /** The approximate top 10: each repo's attention goes into a Count-Min Sketch, and a heap keeps the 10
    * repos with the highest estimates. The answer's attention is the sketch's estimate, never below the
    * true value. Only repos with attention > 0 take part, as in [[exact]].
    *
    * Repos are fed in name order, so the answer is the same on every run (the heap's choices depend on order).
    */
  def approx(scores: Iterable[RepoScore], width: Int, depth: Int): Seq[RepoScore] =
    approxWithSketch(scores, sketch(width, depth))

  /** [[approx]] into a given (empty) sketch, which is left holding the window's counts (the accuracy run
    * measures its memory).
    */
  def approxWithSketch(scores: Iterable[RepoScore], cms: CountMinSketch): Seq[RepoScore] = {
    val heap = new TopKHeap(K)
    scores.filter(_.attention > 0).toVector.sortBy(_.repo).foreach { s =>
      cms.add(s.repo, s.attention)
      heap.offer(s.repo, cms.estimateCount(s.repo))
    }
    // Repos added later can raise an earlier repo's estimate (hash collisions): read the final estimates.
    heap.repos.map(repo => RepoScore(repo, cms.estimateCount(repo))).sorted(byScore)
  }

  /** The `k` repos with the highest scores offered so far, ranked like [[exact]] (equal scores: the repo
    * name that sorts first wins). The head of the queue is the weakest entry, so it is the one replaced.
    * Each repo is offered once per window.
    */
  final class TopKHeap(k: Int) {
    // "Greater" = weaker: lower score, or the same score and a name that sorts later.
    private val weaker = Ordering.by((e: (Long, String)) => (-e._1, e._2))
    private val queue  = mutable.PriorityQueue.empty[(Long, String)](weaker)

    def offer(repo: String, score: Long): Unit =
      if (queue.size < k) queue.enqueue(score -> repo)
      else if (weaker.lt(score -> repo, queue.head)) { queue.dequeue(); queue.enqueue(score -> repo) }

    def repos: Seq[String] = queue.toVector.map(_._2)
  }
}
