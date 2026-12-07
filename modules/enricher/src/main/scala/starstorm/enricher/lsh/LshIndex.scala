package starstorm.enricher.lsh

import java.time.Instant

import starstorm.common.model.LshConfigDoc
import starstorm.common.mongo.Ids

/** Random-hyperplane LSH over embeddings (F12, R12). Turns one embedding into `bands` band keys,
  * stored in `repos.lshBands`. Two vectors with high cosine similarity are likely to share at least one key.
  *
  * The rule must match documents/contracts.md (`lsh_config`) exactly, because the future Python API
  * computes the same keys from the same stored hyperplanes:
  *  - band b (0 to bands − 1) uses hyperplanes b × rowsPerBand to (b + 1) × rowsPerBand − 1, in order
  *  - bit i of the band is '1' when dot(hyperplane, embedding) ≥ 0, else '0'
  *  - the key is [[LshConfigDoc.bandKey]], e.g. "3-10110010"
  *
  * Immutable and serializable, so it can be shared safely.
  */
final class LshIndex private (
    val seed: Long,
    val dim: Int,
    val bands: Int,
    val rowsPerBand: Int,
    hyperplanes: Array[Array[Double]]
) extends Serializable {

  /** The `bands` band keys of `embedding`, in band order. */
  def bandKeys(embedding: Seq[Double]): Seq[String] = {
    require(embedding.length == dim, s"embedding has ${embedding.length} numbers, expected $dim")
    val v = embedding.toArray
    (0 until bands).map { b =>
      val bits = new StringBuilder(rowsPerBand)
      var i    = 0
      while (i < rowsPerBand) {
        bits.append(if (LshIndex.dot(hyperplanes(b * rowsPerBand + i), v) >= 0.0) '1' else '0')
        i += 1
      }
      LshConfigDoc.bandKey(b, bits.toString)
    }
  }

  /** The `lsh_config` document to store once in MongoDB. */
  def toDoc(createdAt: Instant): LshConfigDoc =
    LshConfigDoc(
      _id = Ids.LshConfig,
      seed = seed,
      dim = dim,
      bands = bands,
      rowsPerBand = rowsPerBand,
      hyperplanes = hyperplanes.toSeq.map(_.toSeq),
      createdAt = createdAt
    )
}

object LshIndex {

  /** Defaults from contracts.md: 384-d embeddings (all-MiniLM-L6-v2), 16 bands of 8 bits = 128 hyperplanes. */
  val DefaultDim         = 384
  val DefaultBands       = 16
  val DefaultRowsPerBand = 8

  /** Draws `bands` × `rowsPerBand` hyperplanes with standard Gaussian components from `seed`.
    * The same arguments always give the same hyperplanes. Call it only when `lsh_config` does not exist yet;
    * afterwards load the stored document with [[fromDoc]], so the keys never change.
    */
  def create(
      seed: Long,
      dim: Int = DefaultDim,
      bands: Int = DefaultBands,
      rowsPerBand: Int = DefaultRowsPerBand
  ): LshIndex = {
    require(dim > 0 && bands > 0 && rowsPerBand > 0, "dim, bands and rowsPerBand must be positive")
    val rng    = new java.util.Random(seed)
    val planes = Array.fill(bands * rowsPerBand)(Array.fill(dim)(rng.nextGaussian()))
    new LshIndex(seed, dim, bands, rowsPerBand, planes)
  }

  /** Rebuilds the index from the stored `lsh_config` document. Fails if the document is inconsistent. */
  def fromDoc(doc: LshConfigDoc): LshIndex = {
    require(doc.dim > 0 && doc.bands > 0 && doc.rowsPerBand > 0, "dim, bands and rowsPerBand must be positive")
    require(
      doc.hyperplanes.length == doc.bands * doc.rowsPerBand,
      s"lsh_config has ${doc.hyperplanes.length} hyperplanes, expected ${doc.bands * doc.rowsPerBand}"
    )
    require(doc.hyperplanes.forall(_.length == doc.dim), s"every hyperplane must have ${doc.dim} numbers")
    new LshIndex(doc.seed, doc.dim, doc.bands, doc.rowsPerBand, doc.hyperplanes.map(_.toArray).toArray)
  }

  private def dot(a: Array[Double], b: Array[Double]): Double = {
    var s = 0.0
    var i = 0
    while (i < a.length) { s += a(i) * b(i); i += 1 }
    s
  }
}
