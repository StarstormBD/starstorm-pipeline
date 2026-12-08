package starstorm.enricher.embed

/** Turns a repo's searchable text (its README, or the description from its CreateEvent) into an
  * embedding (F12, R12). The result is stored in `repos.embedding` and fed to
  * [[starstorm.enricher.lsh.LshIndex]] for the band keys.
  *
  * The real implementation runs all-MiniLM-L6-v2 (384 numbers, documents/contracts.md); tests use a fake.
  * Pass one in through the enricher's constructor. An embedder may hold a loaded model, so call `close`
  * when done; `embed` must not be called after `close`.
  */
trait Embedder extends AutoCloseable {

  /** The embedding of `text`: [[Embedder.Dim]] finite numbers. */
  def embed(text: String): Seq[Double]

  /** Frees the model and any native resources. */
  override def close(): Unit
}

object Embedder {

  /** Size of every stored embedding: all-MiniLM-L6-v2 gives 384 numbers (contracts.md, `repos.embedding`). */
  val Dim = 384

  /** Returns `embedding` unchanged if it can be stored: exactly [[Dim]] numbers, none NaN or infinite.
    * Throws IllegalArgumentException otherwise, so a bad vector never reaches MongoDB or the LSH index.
    */
  def checked(embedding: Seq[Double]): Seq[Double] = {
    require(embedding.length == Dim, s"embedding has ${embedding.length} numbers, expected $Dim")
    require(embedding.forall(x => !x.isNaN && !x.isInfinite), "embedding contains NaN or infinite values")
    embedding
  }
}
