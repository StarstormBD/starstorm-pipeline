package starstorm.enricher.embed

import java.nio.file.{Files, Path, Paths}

/** Runs the real all-MiniLM-L6-v2 model. Skipped unless the model files exist in
  * `STARSTORM_MODEL_DIR` (default `data/models/all-MiniLM-L6-v2`, relative to the repo root).
  */
class MiniLmEmbedderIntegrationSpec extends munit.FunSuite {

  private val modelDir: Path =
    Paths.get(sys.env.getOrElse("STARSTORM_MODEL_DIR", "data/models/all-MiniLM-L6-v2"))

  private val modelPresent =
    Files.isRegularFile(modelDir.resolve(MiniLmEmbedder.ModelFile)) &&
      Files.isRegularFile(modelDir.resolve(MiniLmEmbedder.TokenizerFile))

  private var embedder: MiniLmEmbedder = _

  override def beforeAll(): Unit = if (modelPresent) embedder = MiniLmEmbedder.load(modelDir)
  override def afterAll(): Unit  = if (embedder != null) embedder.close()

  private def needsModel(): Unit = assume(modelPresent, s"model files not found in $modelDir")

  private def cosine(a: Seq[Double], b: Seq[Double]): Double = a.zip(b).map { case (x, y) => x * y }.sum

  test("a text gives 384 finite numbers of length 1") {
    needsModel()
    val v = embedder.embed("A Model Context Protocol server for PostgreSQL databases")
    assertEquals(v.length, 384)
    assertEquals(Embedder.checked(v), v)
    assertEqualsDouble(math.sqrt(v.map(x => x * x).sum), 1.0, 1e-6)
  }

  test("the loaded model is reused: the same text gives the same vector") {
    needsModel()
    val a = embedder.embed("vector search library")
    val b = embedder.embed("vector search library")
    a.zip(b).foreach { case (x, y) => assertEqualsDouble(x, y, 1e-9) }
  }

  test("similar texts are closer than unrelated ones") {
    needsModel()
    val mcp    = embedder.embed("MCP server for databases")
    val mcp2   = embedder.embed("Model Context Protocol server that connects to SQL databases")
    val cooking = embedder.embed("Easy recipes for baking sourdough bread at home")
    assert(cosine(mcp, mcp2) > cosine(mcp, cooking), s"${cosine(mcp, mcp2)} vs ${cosine(mcp, cooking)}")
  }

  test("a very long text is truncated safely") {
    needsModel()
    val v = embedder.embed("This README describes a tool. " * 20000)
    assertEquals(Embedder.checked(v).length, 384)
  }

  test("texts are cut at 256 tokens (sentence-transformers), not tokenizer.json's 128") {
    needsModel()
    // "word" is one token. A change after ~150 tokens must still count; a change after ~300 must not.
    val p150 = "word " * 150
    assertNotEquals(embedder.embed(p150 + "apple banana cherry"), embedder.embed(p150 + "rocket engine fuel"))
    val p300 = "word " * 300
    assertEquals(embedder.embed(p300 + "apple banana cherry"), embedder.embed(p300 + "rocket engine fuel"))
  }

  test("blank text is rejected") {
    needsModel()
    intercept[IllegalArgumentException](embedder.embed("   "))
  }

  test("close frees the model; embed after close fails; close twice is safe") {
    needsModel()
    val e = MiniLmEmbedder.load(modelDir)
    e.embed("hello")
    e.close()
    e.close()
    intercept[IllegalStateException](e.embed("hello"))
  }
}
