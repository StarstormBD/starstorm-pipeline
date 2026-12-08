package starstorm.enricher.embed

import java.nio.file.Files

/** Tests that need no model files: input preparation, pooling and the model directory check. */
class MiniLmEmbedderSpec extends munit.FunSuite {

  private def norm(v: Seq[Double]): Double = math.sqrt(v.map(x => x * x).sum)

  test("defaults: 256 tokens (sentence-transformers max_seq_length), model.onnx and tokenizer.json") {
    assertEquals(MiniLmEmbedder.DefaultMaxTokens, 256)
    assertEquals(MiniLmEmbedder.ModelFile, "model.onnx")
    assertEquals(MiniLmEmbedder.TokenizerFile, "tokenizer.json")
  }

  test("prepare trims the text") {
    assertEquals(MiniLmEmbedder.prepare("  MCP server \n"), "MCP server")
  }

  test("prepare rejects empty, blank and null text") {
    intercept[IllegalArgumentException](MiniLmEmbedder.prepare(""))
    intercept[IllegalArgumentException](MiniLmEmbedder.prepare(" \n\t "))
    intercept[IllegalArgumentException](MiniLmEmbedder.prepare(null))
  }

  test("prepare cuts a very long text to maxChars") {
    val long = "word " * 100000
    assertEquals(MiniLmEmbedder.prepare(long).length, MiniLmEmbedder.DefaultMaxChars)
    assertEquals(MiniLmEmbedder.prepare("abcdef", maxChars = 3), "abc")
  }

  test("mean pooling ignores masked tokens, then normalizes to length 1") {
    // 3 tokens × 2 dims; the last token is padding (mask 0) and must not count
    val hidden = Array(1f, 2f, 3f, 4f, 100f, 100f)
    val mask   = Array(1L, 1L, 0L)
    val v      = MiniLmEmbedder.meanPoolNormalize(hidden, mask, dim = 2)
    // mean = (2, 3); length = sqrt(13)
    assertEqualsDouble(v(0), 2 / math.sqrt(13), 1e-12)
    assertEqualsDouble(v(1), 3 / math.sqrt(13), 1e-12)
    assertEqualsDouble(norm(v), 1.0, 1e-12)
  }

  test("pooling a 384-d output gives a vector Embedder.checked accepts") {
    val seqLen = 5
    val rng    = new java.util.Random(1L)
    val hidden = Array.fill(seqLen * Embedder.Dim)(rng.nextGaussian().toFloat)
    val v      = MiniLmEmbedder.meanPoolNormalize(hidden, Array.fill(seqLen)(1L), Embedder.Dim).toSeq
    assertEquals(Embedder.checked(v), v)
    assertEqualsDouble(norm(v), 1.0, 1e-9)
  }

  test("pooling never produces NaN: all-zero output or all-zero mask give zeros") {
    val zeros = MiniLmEmbedder.meanPoolNormalize(Array.fill(6)(0f), Array(1L, 1L, 1L), dim = 2)
    assertEquals(zeros.toSeq, Seq(0.0, 0.0))
    val noMask = MiniLmEmbedder.meanPoolNormalize(Array(1f, 2f), Array(0L), dim = 2)
    assertEquals(noMask.toSeq, Seq(0.0, 0.0))
  }

  test("pooling rejects an output whose size does not match the mask") {
    intercept[IllegalArgumentException](MiniLmEmbedder.meanPoolNormalize(Array(1f, 2f, 3f), Array(1L, 1L), dim = 2))
  }

  test("load fails clearly when the model directory or a file is missing") {
    val dir = Files.createTempDirectory("minilm-test")
    try {
      val noDir = intercept[IllegalArgumentException](MiniLmEmbedder.load(dir.resolve("nope")))
      assert(noDir.getMessage.contains("model directory not found"))

      Files.write(dir.resolve(MiniLmEmbedder.TokenizerFile), "{}".getBytes("UTF-8"))
      val noModel = intercept[IllegalArgumentException](MiniLmEmbedder.load(dir))
      assert(noModel.getMessage.contains("missing model.onnx"))
    } finally {
      Files.deleteIfExists(dir.resolve(MiniLmEmbedder.TokenizerFile))
      Files.deleteIfExists(dir)
    }
  }
}
