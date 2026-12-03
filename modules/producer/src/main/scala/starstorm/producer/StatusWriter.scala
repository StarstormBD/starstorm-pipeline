package starstorm.producer

import java.util.Date
import java.util.concurrent.TimeUnit

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients, MongoCollection}
import com.mongodb.client.model.{Filters, ReplaceOptions}
import org.bson.Document

import starstorm.common.model.StatusDoc
import starstorm.common.mongo.Collections

/** Writes the one `status` document (contract: [[StatusDoc]]) that the future web badge reads:
  * source, speed and the GitHub time reached (R9, R13).
  */
final class StatusWriter(uri: String, database: String) extends AutoCloseable {

  private val client: MongoClient = MongoClients.create(
    MongoClientSettings
      .builder()
      .applyConnectionString(new ConnectionString(uri))
      // Give up after 5 s instead of the default 30 s if MongoDB is down, so the replay isn't held up long.
      .applyToClusterSettings(b => { b.serverSelectionTimeout(5, TimeUnit.SECONDS); () })
      .build()
  )

  private val collection: MongoCollection[Document] =
    client.getDatabase(database).getCollection(Collections.Status)

  /** Replaces the document, or creates it the first time (upsert). Its `_id` is always "producer". */
  def write(status: StatusDoc): Unit =
    collection.replaceOne(Filters.eq("_id", status._id), StatusWriter.toBson(status), new ReplaceOptions().upsert(true))

  override def close(): Unit = client.close()
}

object StatusWriter {

  /** The contract case class as a BSON document: times as BSON dates (contracts.md, convention 2),
    * empty `Option` fields left out.
    */
  def toBson(s: StatusDoc): Document = {
    val doc = new Document("_id", s._id).append("source", s.source)
    s.speed.foreach(speed => doc.append("speed", Int.box(speed)))
    s.githubTime.foreach(time => doc.append("githubTime", Date.from(time)))
    s.lastFile.foreach(file => doc.append("lastFile", file))
    s.nextFileExpectedAt.foreach(time => doc.append("nextFileExpectedAt", Date.from(time)))
    doc.append("delayed", Boolean.box(s.delayed))
    doc.append("updatedAt", Date.from(s.updatedAt))
  }
}
