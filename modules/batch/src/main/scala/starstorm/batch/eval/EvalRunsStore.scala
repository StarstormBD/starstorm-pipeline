package starstorm.batch.eval

import java.time.Instant
import java.util.Date
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients, MongoCollection}
import com.mongodb.client.model.{Filters, ReplaceOptions, Sorts}
import org.bson.Document

import starstorm.common.config.MongoConfig
import starstorm.common.model.{Cost, EvalRunDoc}
import starstorm.common.mongo.Collections

/** The `eval_runs` collection (contracts.md): the accuracy tool writes it, the charts and the future
  * Accuracy page read it. Only the driver uses it, never Spark tasks.
  *
  * Fields are stored as in [[EvalRunDoc]]: `params` and `extraMetrics` as sub-documents of numbers,
  * `approx` and `exact` as `{memoryBytes, timeMs}`, `runAt` as a date.
  */
final class EvalRunsStore(client: MongoClient, database: String) extends AutoCloseable {

  private val collection: MongoCollection[Document] = client.getDatabase(database).getCollection(Collections.EvalRuns)

  /** Writes the run, replacing the document of an earlier run of the same structure, setting and dataset. */
  def save(doc: EvalRunDoc): Unit =
    collection.replaceOne(Filters.eq("_id", doc._id), EvalRunsStore.encode(doc), new ReplaceOptions().upsert(true))

  /** Every run on `dataset`, by structure then `_id`. */
  def forDataset(dataset: String): Seq[EvalRunDoc] =
    collection
      .find(Filters.eq("dataset", dataset))
      .sort(Sorts.ascending("structure", "_id"))
      .into(new java.util.ArrayList[Document]())
      .asScala
      .map(EvalRunsStore.decode)
      .toList

  override def close(): Unit = client.close()
}

object EvalRunsStore {

  /** Connects to `starstorm.mongo`; fails within 10 s when MongoDB doesn't answer. */
  def open(mongo: MongoConfig): EvalRunsStore = {
    val client = MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(mongo.uri))
        .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
        .build()
    )
    new EvalRunsStore(client, mongo.database)
  }

  def encode(d: EvalRunDoc): Document =
    new Document("_id", d._id)
      .append("structure", d.structure)
      .append("params", numbers(d.params))
      .append("metric", d.metric)
      .append("error", d.error)
      .append("extraMetrics", numbers(d.extraMetrics))
      .append("approx", cost(d.approx))
      .append("exact", cost(d.exact))
      .append("dataset", d.dataset)
      .append("runAt", Date.from(d.runAt))

  def decode(doc: Document): EvalRunDoc = {
    def number(d: Document, key: String): Number = d.get(key, classOf[Number])
    def map(key: String): Map[String, Double] =
      Option(doc.get(key, classOf[Document]))
        .map(sub => sub.keySet.asScala.map(k => k -> number(sub, k).doubleValue).toMap)
        .getOrElse(Map.empty)
    def costOf(key: String): Cost = {
      val sub = doc.get(key, classOf[Document])
      Cost(memoryBytes = number(sub, "memoryBytes").longValue, timeMs = number(sub, "timeMs").longValue)
    }
    EvalRunDoc(
      _id = doc.getString("_id"),
      structure = doc.getString("structure"),
      params = map("params"),
      metric = doc.getString("metric"),
      error = number(doc, "error").doubleValue,
      extraMetrics = map("extraMetrics"),
      approx = costOf("approx"),
      exact = costOf("exact"),
      dataset = doc.getString("dataset"),
      runAt = Instant.ofEpochMilli(doc.getDate("runAt").getTime)
    )
  }

  /** Sorted by name, so a document always lists its parameters in the same order. */
  private def numbers(values: Map[String, Double]): Document = {
    val d = new Document()
    values.toSeq.sortBy(_._1).foreach { case (k, v) => d.append(k, Double.box(v)) }
    d
  }

  private def cost(c: Cost): Document =
    new Document("memoryBytes", Long.box(c.memoryBytes)).append("timeMs", Long.box(c.timeMs))
}
