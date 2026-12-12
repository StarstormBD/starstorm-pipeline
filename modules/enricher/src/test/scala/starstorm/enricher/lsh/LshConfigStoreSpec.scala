package starstorm.enricher.lsh

import java.time.Instant
import java.util.concurrent.{Callable, Executors, TimeUnit}

import scala.collection.JavaConverters._

import org.bson.Document

import starstorm.common.lsh.LshIndex
import starstorm.common.mongo.{Collections, Ids}
import starstorm.enricher.MongoTestSupport

/** BSON conversion and dimension check (no MongoDB), then loadOrCreate against a real MongoDB (skipped without one). */
class LshConfigStoreSpec extends MongoTestSupport {

  private val now = Instant.parse("2025-03-12T15:00:00Z")

  private def configs = db.getCollection(Collections.LshConfig)

  private def sameKeys(a: LshIndex, b: LshIndex): Unit = {
    val rng = new java.util.Random(9L)
    (1 to 5).foreach { _ =>
      val v = Seq.fill(384)(rng.nextGaussian())
      assertEquals(a.bandKeys(v), b.bandKeys(v))
    }
  }

  test("toBson / fromBson round trip keeps every field") {
    val doc = LshIndex.create(seed = 7L).toDoc(now)
    assertEquals(LshConfigStore.fromBson(LshConfigStore.toBson(doc)), doc)
  }

  test("fromBson reads numbers stored as other BSON types (int seed, double dim)") {
    val bson = LshConfigStore.toBson(LshIndex.create(seed = 7L, dim = 2, bands = 1, rowsPerBand = 1).toDoc(now))
    bson.put("seed", Int.box(7))
    bson.put("dim", Double.box(2.0))
    val doc = LshConfigStore.fromBson(bson)
    assertEquals((doc.seed, doc.dim), (7L, 2))
  }

  test("checkDim accepts 384 and rejects other sizes") {
    LshConfigStore.checkDim(LshIndex.create(seed = 1L))
    intercept[IllegalArgumentException](LshConfigStore.checkDim(LshIndex.create(seed = 1L, dim = 10)))
  }

  test("loadOrCreate stores one lsh_config the first time") {
    needsMongo()
    val index = new LshConfigStore(db).loadOrCreate(seed = 42L, now = now)
    assertEquals(configs.countDocuments(), 1L)
    val stored = LshConfigStore.fromBson(configs.find().first())
    assertEquals(stored._id, Ids.LshConfig)
    assertEquals((stored.seed, stored.dim, stored.bands, stored.rowsPerBand), (42L, 384, 16, 8))
    assertEquals(stored.hyperplanes.length, 128)
    assertEquals(stored.createdAt, now)
    sameKeys(index, LshIndex.create(seed = 42L))
  }

  test("loadOrCreate reuses the stored config, even when asked for another seed") {
    needsMongo()
    val store  = new LshConfigStore(db)
    val first  = store.loadOrCreate(seed = 42L, now = now)
    val second = store.loadOrCreate(seed = 99L, now = now.plusSeconds(60))
    assertEquals(second.seed, 42L)
    sameKeys(first, second)
    assertEquals(configs.countDocuments(), 1L)
    assertEquals(LshConfigStore.fromBson(configs.find().first()).createdAt, now)
  }

  test("concurrent startup: all callers get the same stored config, and only one document exists") {
    needsMongo()
    val pool = Executors.newFixedThreadPool(8)
    try {
      val tasks = (1 to 8).map { i =>
        new Callable[LshIndex] { def call(): LshIndex = new LshConfigStore(db).loadOrCreate(seed = i.toLong, now = now) }
      }
      val indexes = pool.invokeAll(tasks.asJava).asScala.map(_.get(30, TimeUnit.SECONDS))
      assertEquals(configs.countDocuments(), 1L)
      assertEquals(indexes.map(_.seed).toSet.size, 1)
      indexes.foreach(sameKeys(indexes.head, _))
    } finally pool.shutdownNow()
  }

  test("loadOrCreate fails if the stored config is for another embedding size") {
    needsMongo()
    configs.insertOne(LshConfigStore.toBson(LshIndex.create(seed = 1L, dim = 10).toDoc(now)))
    intercept[IllegalArgumentException](new LshConfigStore(db).loadOrCreate(seed = 1L))
  }

  test("loadOrCreate fails on a malformed stored document") {
    needsMongo()
    configs.insertOne(new Document("_id", Ids.LshConfig).append("seed", 1L))
    intercept[IllegalArgumentException](new LshConfigStore(db).loadOrCreate(seed = 1L))
  }

  test("load (read only): no lsh_config gives a clear error and creates nothing") {
    needsMongo()
    val e = intercept[IllegalStateException](new LshConfigStore(db).load())
    assert(e.getMessage.contains("no lsh_config document yet"), e.getMessage)
    assertEquals(configs.countDocuments(), 0L)
    assert(!db.listCollectionNames().asScala.toSet.contains(Collections.LshConfig), "load must not create the collection")
  }

  test("load (read only): returns the stored hyperplanes and leaves the document unchanged") {
    needsMongo()
    val created = new LshConfigStore(db).loadOrCreate(seed = 42L, now = now)
    val before  = configs.find().first()
    val loaded  = new LshConfigStore(db).load()
    assertEquals((loaded.seed, loaded.dim, loaded.bands, loaded.rowsPerBand), (42L, 384, 16, 8))
    sameKeys(created, loaded)
    assertEquals(configs.countDocuments(), 1L)
    assertEquals(configs.find().first(), before)
  }

  test("load (read only): a malformed or wrong-size stored config is refused, not replaced") {
    needsMongo()
    configs.insertOne(LshConfigStore.toBson(LshIndex.create(seed = 1L, dim = 10).toDoc(now)))
    intercept[IllegalArgumentException](new LshConfigStore(db).load())
    configs.drop()
    val broken = new Document("_id", Ids.LshConfig).append("seed", 1L)
    configs.insertOne(broken)
    intercept[IllegalArgumentException](new LshConfigStore(db).load())
    assertEquals(configs.find().first(), broken)
  }

  /** A valid tiny document (2-d, 1 band of 1 row) to break one field at a time. */
  private def tiny(): Document =
    LshConfigStore.toBson(LshIndex.create(seed = 7L, dim = 2, bands = 1, rowsPerBand = 1).toDoc(now))

  private def malformed(doc: Document, expectedInMessage: String): Unit = {
    val e = intercept[IllegalArgumentException](LshConfigStore.fromBson(doc))
    assert(e.getMessage.contains("malformed lsh_config"), e.getMessage)
    assert(e.getMessage.contains(expectedInMessage), e.getMessage)
  }

  test("fromBson: each malformed field gives a clear IllegalArgumentException") {
    malformed({ val d = tiny(); d.remove("createdAt"); d }, "no createdAt")
    malformed(tiny().append("createdAt", "2025-03-12"), "createdAt is String, expected a date")
    malformed({ val d = tiny(); d.remove("hyperplanes"); d }, "no hyperplanes")
    malformed(tiny().append("hyperplanes", "oops"), "hyperplanes is String, expected an array")
    malformed(tiny().append("hyperplanes", java.util.Arrays.asList("oops")), "hyperplanes[0] is String, expected an array")
    malformed(tiny().append("hyperplanes", java.util.Arrays.asList(java.util.Arrays.asList(1.0, "x"))), "hyperplanes[0][1] is String")
    malformed(tiny().append("hyperplanes", java.util.Arrays.asList(java.util.Arrays.asList(1.0, null))), "hyperplanes[0][1] is null")
    malformed(tiny().append("dim", "384"), "dim is String, expected a number")
    malformed(tiny().append("dim", Double.box(2.5)), "dim is 2.5, expected a whole number")
    malformed(tiny().append("bands", Long.box(1L << 40)), "bands is 1099511627776, out of range")
    malformed(tiny().append("_id", Int.box(1)), "_id is Integer, expected a string")
  }

  test("a database error other than a duplicate key is not swallowed") {
    needsMongo()
    // A validator that every lsh_config document fails: the insert is refused with DocumentValidationFailure.
    db.createCollection(
      Collections.LshConfig,
      new com.mongodb.client.model.CreateCollectionOptions()
        .validationOptions(new com.mongodb.client.model.ValidationOptions().validator(new Document("seed", new Document("$type", "string"))))
    )
    val e = intercept[com.mongodb.MongoWriteException](new LshConfigStore(db).loadOrCreate(seed = 1L))
    assertNotEquals(e.getError.getCategory, com.mongodb.ErrorCategory.DUPLICATE_KEY)
    assertEquals(configs.countDocuments(), 0L)
  }
}
