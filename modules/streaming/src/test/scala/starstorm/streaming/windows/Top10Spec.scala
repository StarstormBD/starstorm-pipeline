package starstorm.streaming.windows

import scala.util.Random

import starstorm.common.model.RepoScore

/** The top 10 rules (STA-16) on plain Scala values: order, ties, edge cases, the sketch's guarantees. */
class Top10Spec extends munit.FunSuite {

  private def scores(pairs: (String, Long)*): Seq[RepoScore] = pairs.map { case (r, a) => RepoScore(r, a) }

  /** 30 repos with attention 1 to 30, named so name order and score order differ. */
  private val thirty: Seq[RepoScore] = (1 to 30).map(i => RepoScore(f"r/${(i * 7) % 31}%02d", i.toLong))

  test("ε = 0.001 and δ = 0.01 give width 2,719 and depth 5 (ERD §7)") {
    assertEquals(Top10.width(0.001), 2719)
    assertEquals(Top10.depth(0.01), 5)
  }

  test("exact: highest attention first, equal attention by repo name, at most 10") {
    val top = Top10.exact(thirty)
    assertEquals(top.map(_.attention), (30L to 21L by -1L).toVector)
    assertEquals(
      Top10.exact(scores("b/b" -> 5, "a/a" -> 5, "c/c" -> 7)).map(_.repo),
      Seq("c/c", "a/a", "b/b")
    )
  }

  test("edge cases: fewer than 10 active repos gives only those; no stars or forks gives an empty list") {
    assertEquals(Top10.exact(scores("a/a" -> 3, "b/b" -> 0, "c/c" -> 1)).map(_.repo), Seq("a/a", "c/c"))
    assertEquals(Top10.exact(scores("a/a" -> 0, "b/b" -> 0)), Seq.empty)
    assertEquals(Top10.exact(Seq.empty), Seq.empty)
    assertEquals(Top10.approx(scores("a/a" -> 0), 2719, 5), Seq.empty)
    assertEquals(Top10.approx(scores("a/a" -> 3, "c/c" -> 1), 2719, 5).map(_.repo), Seq("a/a", "c/c"))
  }

  test("exactWithTies keeps every repo tied with the 10th") {
    val tied = (1 to 9).map(i => RepoScore(s"top/$i", 100L + i)) ++ (1 to 3).map(i => RepoScore(s"tie/$i", 50L))
    assertEquals(Top10.exactWithTies(tied :+ RepoScore("low/1", 10L)).size, 12)
    assertEquals(Top10.exact(tied).size, 10)
  }

  test("with a wide sketch the approximate top 10 is the exact one") {
    assertEquals(Top10.approx(thirty, 2719, 5), Top10.exact(thirty))
  }

  test("the sketch never under-counts, and the answer doesn't depend on the input order") {
    val many = (1 to 2000).map(i => RepoScore(s"repo/$i", (i % 97).toLong + 1))
    val top  = Top10.approx(many, 50, 3)
    val real = many.map(s => s.repo -> s.attention).toMap
    assertEquals(top.size, 10)
    top.foreach(s => assert(s.attention >= real(s.repo), s"${s.repo}: estimate ${s.attention} < ${real(s.repo)}"))
    assertEquals(Top10.approx(new Random(7).shuffle(many), 50, 3), top)
  }

  test("a 1 x 1 sketch counts everything in one cell: every estimate is the window's total") {
    val top = Top10.approx(thirty, 1, 1)
    assertEquals(top.size, 10)
    assert(top.forall(_.attention == thirty.map(_.attention).sum))
  }

  test("the heap keeps the k highest, equal scores by repo name") {
    val heap = new Top10.TopKHeap(3)
    Seq("e" -> 5L, "a" -> 1L, "d" -> 5L, "c" -> 9L, "b" -> 5L).foreach { case (r, s) => heap.offer(r, s) }
    assertEquals(heap.repos.toSet, Set("c", "b", "d"))
  }
}
