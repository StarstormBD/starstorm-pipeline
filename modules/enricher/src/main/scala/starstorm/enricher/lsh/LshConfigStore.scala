package starstorm.enricher.lsh

import java.time.Instant
import java.util.Date

import scala.collection.JavaConverters._

import com.mongodb.{ErrorCategory, MongoWriteException}
import com.mongodb.client.{MongoCollection, MongoDatabase}
import com.mongodb.client.model.Filters
import org.bson.Document
import org.slf4j.LoggerFactory

import starstorm.common.lsh.LshIndex
import starstorm.common.model.LshConfigDoc
import starstorm.common.mongo.{Collections, Ids}
import starstorm.enricher.embed.Embedder

/** Keeps the one `lsh_config` document (contract: [[LshConfigDoc]]): the hyperplanes every band key in
  * `repos.lshBands` was computed with. Written once, then only read, so keys never change after a restart.
  *
  * It gets the database from `EnricherMain`, which owns the MongoClient, so it opens and closes nothing.
  */
final class LshConfigStore(database: MongoDatabase) {
  private val log                                   = LoggerFactory.getLogger(getClass)
  private val collection: MongoCollection[Document] = database.getCollection(Collections.LshConfig)

  /** The stored LSH index, created from `seed` if there is none yet.
    *
    * Safe when several enrichers start at once: each tries to insert its candidate with the fixed `_id`
    * "lsh"; MongoDB keeps only the first, the others get a duplicate-key error and ignore it. Then every
    * caller reads the stored document back, so all of them use the same hyperplanes.
    * If the stored settings differ from the ones asked for, the stored ones win (with a warning).
    * Fails if the stored embedding size is not [[Embedder.Dim]].
    */
  def loadOrCreate(
      seed: Long,
      bands: Int = LshIndex.DefaultBands,
      rowsPerBand: Int = LshIndex.DefaultRowsPerBand,
      now: Instant = Instant.now()
  ): LshIndex = {
    val candidate = LshIndex.create(seed, Embedder.Dim, bands, rowsPerBand)
    try {
      collection.insertOne(LshConfigStore.toBson(candidate.toDoc(now)))
      log.info(s"created lsh_config: seed $seed, $bands bands x $rowsPerBand rows")
    } catch {
      case e: MongoWriteException if e.getError.getCategory == ErrorCategory.DUPLICATE_KEY => () // already stored
    }

    val stored = Option(collection.find(Filters.eq("_id", Ids.LshConfig)).first())
      .getOrElse(throw new IllegalStateException("lsh_config missing right after insert"))
    val index = LshConfigStore.checkDim(LshIndex.fromDoc(LshConfigStore.fromBson(stored)))
    if (index.seed != seed || index.bands != bands || index.rowsPerBand != rowsPerBand)
      log.warn(
        s"stored lsh_config (seed ${index.seed}, ${index.bands}x${index.rowsPerBand}) differs from the requested " +
          s"(seed $seed, ${bands}x$rowsPerBand); using the stored one so existing band keys stay valid"
      )
    index
  }

  /** The stored LSH index, read only: never creates, changes or deletes the `lsh_config` document. For readers
    * (search, similar repos), which must use the hyperplanes the stored band keys were computed with.
    *
    * @throws IllegalStateException    if there is no `lsh_config` yet (the enricher creates it at its first start)
    * @throws IllegalArgumentException if the stored document is malformed or not for [[Embedder.Dim]]-number embeddings
    */
  def load(): LshIndex = {
    val stored = Option(collection.find(Filters.eq("_id", Ids.LshConfig)).first()).getOrElse(
      throw new IllegalStateException(
        s"no ${Collections.LshConfig} document yet: start the enricher once (it creates it), then search"
      )
    )
    LshConfigStore.checkDim(LshIndex.fromDoc(LshConfigStore.fromBson(stored)))
  }
}

object LshConfigStore {

  /** Fails unless `index` works on [[Embedder.Dim]]-number embeddings. */
  def checkDim(index: LshIndex): LshIndex = {
    require(index.dim == Embedder.Dim, s"lsh_config has dim ${index.dim}, but embeddings have ${Embedder.Dim} numbers")
    index
  }

  /** The contract case class as a BSON document; `createdAt` as a BSON date (contracts.md, convention 2). */
  def toBson(d: LshConfigDoc): Document =
    new Document("_id", d._id)
      .append("seed", Long.box(d.seed))
      .append("dim", Int.box(d.dim))
      .append("bands", Int.box(d.bands))
      .append("rowsPerBand", Int.box(d.rowsPerBand))
      .append("hyperplanes", d.hyperplanes.map(_.map(Double.box).asJava).asJava)
      .append("createdAt", Date.from(d.createdAt))

  /** Reads a stored `lsh_config` document. Numbers may be any BSON number type. A missing field or a
    * value of the wrong type throws IllegalArgumentException naming the field.
    */
  def fromBson(doc: Document): LshConfigDoc = {
    def bad(msg: String) = throw new IllegalArgumentException(s"malformed lsh_config: $msg")

    def field(key: String): AnyRef = Option(doc.get(key)).getOrElse(bad(s"no $key"))

    def num(key: String): Number = field(key) match {
      case n: Number => n
      case other     => bad(s"$key is ${other.getClass.getSimpleName}, expected a number")
    }

    def whole(key: String): Long = {
      val n = num(key)
      if (n.doubleValue != math.rint(n.doubleValue)) bad(s"$key is $n, expected a whole number")
      n.longValue
    }

    def int(key: String): Int = {
      val v = whole(key)
      if (v < Int.MinValue || v > Int.MaxValue) bad(s"$key is $v, out of range")
      v.toInt
    }

    val id = field("_id") match {
      case s: String => s
      case other     => bad(s"_id is ${other.getClass.getSimpleName}, expected a string")
    }
    val createdAt = field("createdAt") match {
      case d: Date => d.toInstant
      case other   => bad(s"createdAt is ${other.getClass.getSimpleName}, expected a date")
    }
    val hyperplanes = field("hyperplanes") match {
      case planes: java.util.List[_] =>
        planes.asScala.toVector.zipWithIndex.map {
          case (plane: java.util.List[_], i) =>
            plane.asScala.toVector.zipWithIndex.map {
              case (x: Number, _) => x.doubleValue
              case (x, j)         => bad(s"hyperplanes[$i][$j] is ${Option(x).fold("null")(_.getClass.getSimpleName)}, expected a number")
            }
          case (other, i) => bad(s"hyperplanes[$i] is ${Option(other).fold("null")(_.getClass.getSimpleName)}, expected an array")
        }
      case other => bad(s"hyperplanes is ${other.getClass.getSimpleName}, expected an array")
    }

    LshConfigDoc(
      _id = id,
      seed = whole("seed"),
      dim = int("dim"),
      bands = int("bands"),
      rowsPerBand = int("rowsPerBand"),
      hyperplanes = hyperplanes,
      createdAt = createdAt
    )
  }
}
