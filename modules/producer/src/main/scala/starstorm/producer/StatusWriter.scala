package starstorm.producer

import java.util.Date

import com.mongodb.client.{MongoCollection, MongoDatabase}
import com.mongodb.client.model.{Filters, ReplaceOptions}
import org.bson.Document

import starstorm.common.model.{SourceName, StatusDoc}
import starstorm.common.mongo.{Collections, Ids}

/** Writes the one `status` document (contract: [[StatusDoc]]) that the future web badge reads:
  * source, speed and the GitHub time reached, and in live mode when the next file is expected and whether
  * it is delayed (R9, R13). Live mode also reads it back at start, to resume after the last hour sent.
  *
  * It gets the database from `ProducerMain`, which owns the producer's single `MongoClient` and closes
  * it. So this class opens and closes nothing itself.
  */
final class StatusWriter(database: MongoDatabase) {

  private val collection: MongoCollection[Document] = database.getCollection(Collections.Status)

  /** Replaces the document, or creates it the first time (upsert). Its `_id` is always "producer". */
  def write(status: StatusDoc): Unit =
    collection.replaceOne(Filters.eq("_id", status._id), StatusWriter.toBson(status), new ReplaceOptions().upsert(true))

  /** The last hour fully sent by an earlier live run (`lastFile`), so a restarted live producer goes on
    * from there. None if there is no status yet or the earlier run was a replay.
    */
  def lastLiveFile(): Option[String] =
    Option(collection.find(Filters.eq("_id", Ids.ProducerStatus)).first())
      .filter(doc => doc.getString("source") == SourceName.Live)
      .flatMap(doc => Option(doc.getString("lastFile")))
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
