package starstorm.batch.eval

/** The shared error measures (ERD §7): every experiment scores with these. */
class ErrorsSpec extends munit.FunSuite {

  private def close(actual: Double, expected: Double): Unit = assertEqualsDouble(actual, expected, 1e-12)

  test("relative error is |approx - exact| / exact, either side of the truth") {
    close(Errors.relativeError(102, 100), 0.02)
    close(Errors.relativeError(98, 100), 0.02)
    close(Errors.relativeError(100, 100), 0.0)
    intercept[IllegalArgumentException](Errors.relativeError(1, 0)) // no relative error against 0
  }

  test("top-k overlap counts the approximate picks that are really in the top k") {
    val exact = Map("a" -> 50L, "b" -> 40L, "c" -> 30L, "d" -> 20L, "e" -> 10L)
    assertEquals(Errors.topKOverlap(Seq("a", "b", "c"), exact, k = 3), 3)
    assertEquals(Errors.topKOverlap(Seq("c", "a", "b"), exact, k = 3), 3) // order inside the top k doesn't matter
    assertEquals(Errors.topKOverlap(Seq("a", "b", "d"), exact, k = 3), 2)
    assertEquals(Errors.topKOverlap(Seq("a", "x", "y"), exact, k = 3), 1) // x, y have no exact count
    assertEquals(Errors.topKOverlap(Seq("a", "b", "c", "d"), exact, k = 3), 3) // only the first k picks count
    assertEquals(Errors.topKOverlap(Seq("a", "a", "a"), exact, k = 3), 1)      // a repeated pick counts once
  }

  test("top-k overlap: a pick tied with the exact k-th item is right") {
    // c and d share the 3rd place: both {a, b, c} and {a, b, d} are correct top 3s
    val exact = Map("a" -> 50L, "b" -> 40L, "c" -> 30L, "d" -> 30L, "e" -> 10L)
    assertEquals(Errors.topKOverlap(Seq("a", "b", "d"), exact, k = 3), 3)
    assertEquals(Errors.topKOverlap(Seq("a", "b", "e"), exact, k = 3), 2)
  }

  test("top-k overlap with fewer than k items: every item is in the top k") {
    assertEquals(Errors.topKOverlap(Seq("a", "b"), Map("a" -> 5L, "b" -> 1L), k = 10), 2)
    assertEquals(Errors.topKOverlap(Seq("a"), Map.empty[String, Long], k = 10), 0)
  }

  test("recall@k is the share of the exact top k found in the approximate top k") {
    val exact = (1 to 10).map(i => s"r$i")
    close(Errors.recallAtK(exact, exact), 1.0)
    close(Errors.recallAtK(exact.take(8) ++ Seq("x", "y"), exact), 0.8)
    close(Errors.recallAtK(exact.reverse, exact), 1.0)
    close(Errors.recallAtK(Seq.empty, exact), 0.0)
    close(Errors.recallAtK(Seq("r1", "x"), Seq("r1", "r2")), 0.5) // fewer than k exact items
    intercept[IllegalArgumentException](Errors.recallAtK(Seq("a"), Seq.empty))
  }

  test("false-positive rate is false positives over the items really absent; false negatives counted apart") {
    val exact  = Map("in1" -> true, "in2" -> true, "out1" -> false, "out2" -> false, "out3" -> false, "out4" -> false)
    val approx = exact ++ Map("out1" -> true)
    close(Errors.falsePositiveRate(approx, exact), 0.25)
    assertEquals(Errors.falseNegatives(approx, exact), 0)
    assertEquals(Errors.falseNegatives(exact ++ Map("in1" -> false), exact), 1)
    intercept[IllegalArgumentException](Errors.falsePositiveRate(Map("a" -> true), exact))        // different items
    intercept[IllegalArgumentException](Errors.falsePositiveRate(Map("a" -> true), Map("a" -> true))) // nothing absent
  }

  test("Score.ofMean: mean, nearest-rank p50 / p95, max and n") {
    val s = Score.ofMean((1 to 100).map(_ / 100.0))
    close(s.error, 0.505)
    close(s.extraMetrics("p50"), 0.50)
    close(s.extraMetrics("p95"), 0.95)
    close(s.extraMetrics("max"), 1.00)
    close(s.extraMetrics("n"), 100)
    assertEquals(Score.ofMean(Seq(0.3)).extraMetrics("p95"), 0.3)
    intercept[IllegalArgumentException](Score.ofMean(Seq.empty))
    intercept[IllegalArgumentException](Score.ofMean(Seq(0.1, Double.NaN)))
  }

  test("Memory.estimate sees a bigger set as bigger") {
    val small = Memory.estimate(Set("a", "b"))
    val big   = Memory.estimate((1 to 10000).map(i => s"user-$i").toSet)
    assert(small > 0)
    assert(big > small * 100, s"$big vs $small")
  }
}
