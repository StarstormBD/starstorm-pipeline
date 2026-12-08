package starstorm.enricher.lsh

import java.time.Instant

import starstorm.common.model.LshConfigDoc
import starstorm.common.mongo.Ids

class LshIndexSpec extends munit.FunSuite {

  private val index = LshIndex.create(seed = 42L)

  private def randomVector(seed: Long, dim: Int = LshIndex.DefaultDim): Seq[Double] = {
    val rng = new java.util.Random(seed)
    Seq.fill(dim)(rng.nextGaussian())
  }

  /** A tiny hand-made config: 2-d, 2 bands of 2 bits, so the expected keys can be worked out by hand. */
  private val tinyDoc = LshConfigDoc(
    _id = Ids.LshConfig,
    seed = 0L,
    dim = 2,
    bands = 2,
    rowsPerBand = 2,
    hyperplanes = Seq(Seq(1.0, 0.0), Seq(0.0, 1.0), Seq(-1.0, 0.0), Seq(1.0, -1.0)),
    createdAt = Instant.parse("2025-03-12T00:00:00Z")
  )

  test("defaults: 16 keys in band order, each 'band-8bits' as in contracts.md") {
    val keys = index.bandKeys(randomVector(1L))
    assertEquals(keys.length, 16)
    keys.zipWithIndex.foreach { case (key, b) =>
      assert(key.matches(s"$b-[01]{8}"), s"bad key $key for band $b")
    }
  }

  test("keys follow the contract rule exactly (hand-checked tiny config)") {
    val tiny = LshIndex.fromDoc(tinyDoc)
    // v = (2, -1): dots are 2, -1 | -2, 3  ->  band 0 "10", band 1 "01"
    assertEquals(tiny.bandKeys(Seq(2.0, -1.0)), Seq("0-10", "1-01"))
    // v = (0, 0): every dot is 0, and 0 counts as '1'
    assertEquals(tiny.bandKeys(Seq(0.0, 0.0)), Seq("0-11", "1-11"))
  }

  test("the same seed gives the same hyperplanes and keys; another seed does not") {
    val v = randomVector(7L)
    assertEquals(LshIndex.create(seed = 42L).bandKeys(v), index.bandKeys(v))
    assertNotEquals(LshIndex.create(seed = 43L).toDoc(Instant.EPOCH).hyperplanes, index.toDoc(Instant.EPOCH).hyperplanes)
  }

  test("toDoc / fromDoc round trip keeps the config and the keys") {
    val createdAt = Instant.parse("2025-03-12T15:00:00Z")
    val doc       = index.toDoc(createdAt)
    assertEquals(doc._id, Ids.LshConfig)
    assertEquals((doc.seed, doc.dim, doc.bands, doc.rowsPerBand), (42L, 384, 16, 8))
    assertEquals(doc.hyperplanes.length, 128)
    assert(doc.hyperplanes.forall(_.length == 384))
    assertEquals(doc.createdAt, createdAt)

    val v = randomVector(3L)
    assertEquals(LshIndex.fromDoc(doc).bandKeys(v), index.bandKeys(v))
  }

  test("only the direction matters: a scaled vector has the same keys") {
    val v = randomVector(5L)
    assertEquals(index.bandKeys(v.map(_ * 3.5)), index.bandKeys(v))
  }

  test("a near-identical vector shares most bands; an unrelated one shares few") {
    val v     = randomVector(11L)
    val noise = randomVector(12L)
    val near  = v.zip(noise).map { case (a, n) => a + 0.05 * n } // cosine ~ 0.999
    val far   = randomVector(13L)                                 // cosine ~ 0

    def shared(a: Seq[Double], b: Seq[Double]): Int =
      index.bandKeys(a).toSet.intersect(index.bandKeys(b).toSet).size

    assert(shared(v, near) >= 12, s"near shared only ${shared(v, near)} of 16 bands")
    assert(shared(v, far) <= 2, s"far shared ${shared(v, far)} of 16 bands")
  }

  test("an embedding of the wrong size is rejected") {
    intercept[IllegalArgumentException](index.bandKeys(Seq.fill(383)(0.1)))
  }

  test("fromDoc rejects an inconsistent lsh_config") {
    intercept[IllegalArgumentException](LshIndex.fromDoc(tinyDoc.copy(bands = 3)))
    intercept[IllegalArgumentException](LshIndex.fromDoc(tinyDoc.copy(dim = 3)))
  }
}
