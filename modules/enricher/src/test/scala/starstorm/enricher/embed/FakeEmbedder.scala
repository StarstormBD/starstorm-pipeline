package starstorm.enricher.embed

/** Test-only [[Embedder]]: no model. The same text always gives the same unit-length vector of
  * [[Embedder.Dim]] numbers (random, seeded by the text), so tests are repeatable. It does not capture
  * meaning: different texts give unrelated vectors.
  */
final class FakeEmbedder extends Embedder {
  private var closed = false

  /** Texts embedded so far, in order. */
  var calls: Vector[String] = Vector.empty

  override def embed(text: String): Seq[Double] = {
    if (closed) throw new IllegalStateException("embedder is closed")
    calls :+= text
    val rng  = new java.util.Random(text.hashCode.toLong)
    val raw  = Seq.fill(Embedder.Dim)(rng.nextGaussian())
    val norm = math.sqrt(raw.map(x => x * x).sum)
    raw.map(_ / norm)
  }

  override def close(): Unit = closed = true

  def isClosed: Boolean = closed
}
