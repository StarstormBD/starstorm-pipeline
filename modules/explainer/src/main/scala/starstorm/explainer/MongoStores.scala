package starstorm.explainer

import java.util.Date

import scala.collection.JavaConverters._

import com.mongodb.client.MongoDatabase
import com.mongodb.client.model.{Filters, Projections, Updates}
import org.bson.Document

import starstorm.common.model.AlertExplanation
import starstorm.common.mongo.Collections
import starstorm.explainer.llm.RepoText

/** `alerts` in MongoDB. Only the explainer's 3 fields are written ($set), so Q2's fields stay as Q2 wrote them. */
final class MongoAlertStore(database: MongoDatabase) extends AlertStore {
  private val alerts = database.getCollection(Collections.Alerts)

  override def unexplained(): Seq[PendingAlert] =
    alerts
      .find(Filters.exists("explainedAt", false))
      .projection(Projections.include("repo"))
      .sort(new Document("updatedAt", 1))
      .into(new java.util.ArrayList[Document]())
      .asScala
      .flatMap(d => Option(d.getString("repo")).map(PendingAlert(d.getString("_id"), _)))
      .toSeq

  /** No upsert: an alert Q2 hasn't written yet is not created half-empty. */
  override def save(e: AlertExplanation): Boolean =
    alerts
      .updateOne(
        Filters.eq("_id", e._id),
        Updates.combine(Updates.set("category", e.category), Updates.set("reason", e.reason), Updates.set("explainedAt", Date.from(e.explainedAt)))
      )
      .getMatchedCount > 0
}

/** The enricher's fields of `repos` in MongoDB. */
final class MongoRepoTexts(database: MongoDatabase) extends RepoTexts {
  private val repos = database.getCollection(Collections.Repos)

  override def lookup(repo: String): Option[RepoRecord] =
    Option(
      repos
        .find(Filters.eq("_id", repo))
        .projection(Projections.include("enrichStatus", "readme", "description", "topics"))
        .first()
    ).map { d =>
      val topics = Option(d.getList("topics", classOf[String])).map(_.asScala.toSeq).getOrElse(Seq.empty)
      RepoRecord(
        Option(d.getString("enrichStatus")),
        RepoText(repo, Option(d.getString("readme")), Option(d.getString("description")), topics)
      )
    }
}
