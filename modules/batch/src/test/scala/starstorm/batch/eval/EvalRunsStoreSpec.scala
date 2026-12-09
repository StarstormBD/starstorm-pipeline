package starstorm.batch.eval

import org.bson.Document

import starstorm.common.model.Structure
import starstorm.common.mongo.Collections

import EvalDocs.doc

/** `eval_runs` in a real MongoDB (skipped when none answers): the stored shape, replace on rerun. */
class EvalRunsStoreSpec extends MongoTestSupport {

  private def store = new EvalRunsStore(client, db.getName) // never closed here: the suite closes the client

  test("a run is stored with the contract's field names and types, and read back equal") {
    needsMongo()
    val run = doc(Structure.Bloom, Map("n" -> 50000.0, "fpp" -> 0.01), 0.0102, 59907, extra = Map("falseNegatives" -> 0.0))
    store.save(run)

    val raw = db.getCollection(Collections.EvalRuns).find().first()
    assertEquals(raw.getString("_id"), "bloom|2025-03-12|fpp=0.01,n=50000.0")
    assertEquals(raw.get("params", classOf[Document]).keySet().toArray.toSeq, Seq("fpp", "n"))
    assertEquals(raw.get("params", classOf[Document]).getDouble("n"), Double.box(50000.0))
    assertEquals(raw.get("approx", classOf[Document]).getLong("memoryBytes"), Long.box(59907L))
    assertEquals(raw.get("exact", classOf[Document]).getLong("timeMs"), Long.box(950L))
    assert(raw.get("runAt").isInstanceOf[java.util.Date], "runAt is a BSON date")
    assertEquals(raw.getString("metric"), "false_positive_rate")

    assertEquals(store.forDataset("2025-03-12"), Seq(run))
  }

  test("rerunning a setting replaces its document; other settings and datasets stay") {
    needsMongo()
    store.save(doc(Structure.Hll, Map("rsd" -> 0.02), 0.020, 3280))
    store.save(doc(Structure.Hll, Map("rsd" -> 0.05), 0.040, 416))
    store.save(doc(Structure.Hll, Map("rsd" -> 0.02), 0.018, 3280)) // rerun
    store.save(doc(Structure.Hll, Map("rsd" -> 0.02), 0.025, 3280, dataset = "2025-03-11"))

    val docs = store.forDataset("2025-03-12")
    assertEquals(docs.map(d => d._id -> d.error), Seq("hll|2025-03-12|rsd=0.02" -> 0.018, "hll|2025-03-12|rsd=0.05" -> 0.040))
    assertEquals(db.getCollection(Collections.EvalRuns).countDocuments(), 3L)
  }
}
