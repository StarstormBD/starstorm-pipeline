package starstorm.producer

import java.util.Date

import com.mongodb.client.{MongoCollection, MongoDatabase}
import com.mongodb.client.model.{Filters, ReplaceOptions}
import org.bson.Document

import starstorm.common.model.StatusDoc
import starstorm.common.mongo.Collections

/** Writes the one `status` document (contract: [[StatusDoc]]) that the future web badge reads:
  * source, speed and the GitHub time reached (R9, R13).
  *
  * It gets the database from `ProducerMain`, which owns the producer's single `MongoClient` and closes
  * it. So this class opens and closes nothing itself.
  */
final class StatusWriter(database: MongoDatabase) {

  private val collection: MongoCollection[Document] = database.getCollection(Collections.Status)

  /** Replaces the document, or creates it the first time (upsert). Its `_id` is always "producer". */
  def write(status: StatusDoc): Unit =
    collection.replaceOne(Filters.eq("_id", status._id), StatusWriter.toBson(status), new ReplaceOptions().upsert(true))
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
