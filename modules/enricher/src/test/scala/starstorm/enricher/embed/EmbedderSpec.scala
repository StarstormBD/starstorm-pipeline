package starstorm.enricher.embed

import starstorm.enricher.lsh.LshIndex

class EmbedderSpec extends munit.FunSuite {

  test("Dim matches the contract (all-MiniLM-L6-v2, 384 numbers) and the LSH default") {
    assertEquals(Embedder.Dim, 384)
    assertEquals(Embedder.Dim, LshIndex.DefaultDim)
  }

  test("checked accepts a 384-number finite vector and returns it unchanged") {
    val v = Seq.tabulate(Embedder.Dim)(i => i * 0.001)
    assertEquals(Embedder.checked(v), v)
  }

  test("checked rejects a vector of the wrong size") {
    intercept[IllegalArgumentException](Embedder.checked(Seq.fill(383)(0.1)))
    intercept[IllegalArgumentException](Embedder.checked(Seq.fill(385)(0.1)))
    intercept[IllegalArgumentException](Embedder.checked(Seq.empty))
  }

  test("checked rejects NaN and infinite values") {
    val ok = Seq.fill(Embedder.Dim)(0.1)
    intercept[IllegalArgumentException](Embedder.checked(ok.updated(5, Double.NaN)))
    intercept[IllegalArgumentException](Embedder.checked(ok.updated(5, Double.PositiveInfinity)))
    intercept[IllegalArgumentException](Embedder.checked(ok.updated(5, Double.NegativeInfinity)))
  }

  test("fake: valid 384-number unit vector") {
    val v = new FakeEmbedder().embed("MCP server for Postgres")
    assertEquals(Embedder.checked(v), v)
    assertEqualsDouble(math.sqrt(v.map(x => x * x).sum), 1.0, 1e-9)
  }

  test("fake: the same text gives the same vector; another text does not") {
    val e = new FakeEmbedder()
    assertEquals(e.embed("a"), e.embed("a"))
    assertNotEquals(e.embed("a"), e.embed("b"))
    assertEquals(e.calls, Vector("a", "a", "a", "b"))
  }

  test("fake: embed after close fails") {
    val e = new FakeEmbedder()
    e.close()
    assert(e.isClosed)
    intercept[IllegalStateException](e.embed("a"))
  }

  test("an Embedder works with try/finally close, as AutoCloseable") {
    val e: Embedder = new FakeEmbedder()
    try e.embed("x")
    finally e.close()
    assert(e.asInstanceOf[FakeEmbedder].isClosed)
  }

  test("an embedding feeds LshIndex: 16 band keys") {
    val keys = LshIndex.create(seed = 42L).bandKeys(new FakeEmbedder().embed("vector search in Scala"))
    assertEquals(keys.length, 16)
  }
}
