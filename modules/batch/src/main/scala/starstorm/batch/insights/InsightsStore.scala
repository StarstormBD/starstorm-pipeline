package starstorm.batch.insights

import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients}
import com.mongodb.client.model.Filters
import org.bson.Document

import starstorm.common.config.MongoConfig
import starstorm.common.model._
import starstorm.common.mongo.{Collections, Ids}

/** One day's insights as read back from MongoDB. `trendingLead` is None for a day without archived Trending pages. */
final case class DayInsights(
    peakHours: Seq[PeakHourRow],
    trendDurations: Seq[TrendDurationRow],
    topCategories: Seq[CategoryCountRow],
    trendingLead: Option[Seq[TrendingLeadRow]]
)

/** Reads the `insights` collection (contracts.md) for the charts. [[InsightsJob]] writes it. */
final class InsightsStore(client: MongoClient, database: String) extends AutoCloseable {

  private val collection = client.getDatabase(database).getCollection(Collections.Insights)

  /** The day's insights, or None if the job has not run for it. */
  def forDay(day: DayRange): Option[DayInsights] = {
    def rows(query: String): Option[Seq[Document]] =
      Option(collection.find(Filters.eq("_id", Ids.insight(query, day.from, day.to))).first())
        .map(_.getList("rows", classOf[Document]).asScala.toList)

    rows(InsightQuery.PeakHours).map { hours =>
      DayInsights(
        peakHours = hours.map(InsightsStore.peakHour),
        trendDurations = rows(InsightQuery.TrendDuration).getOrElse(Nil).map(InsightsStore.trendDuration),
        topCategories = rows(InsightQuery.TopCategories).getOrElse(Nil).map(InsightsStore.categoryCount),
        trendingLead = rows(InsightQuery.TrendingLead).map(_.map(InsightsStore.trendingLead))
      )
    }
  }

  override def close(): Unit = client.close()
}

object InsightsStore {

  /** Connects to `starstorm.mongo`; fails within 10 s when MongoDB doesn't answer. */
  def open(mongo: MongoConfig): InsightsStore =
    new InsightsStore(
      MongoClients.create(
        MongoClientSettings
          .builder()
          .applyConnectionString(new ConnectionString(mongo.uri))
          .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
          .build()
      ),
      mongo.database
    )

  private def number(d: Document, key: String): Number = d.get(key, classOf[Number])
  private def instant(d: Document, key: String): Instant = d.getDate(key).toInstant

  def peakHour(d: Document): PeakHourRow =
    PeakHourRow(number(d, "hour").intValue, d.getString("eventType"), number(d, "events").longValue, number(d, "windows").intValue)

  def trendDuration(d: Document): TrendDurationRow =
    TrendDurationRow(
      d.getString("repo"), d.getString("alertId"), instant(d, "start"), instant(d, "end"), number(d, "durationMinutes").longValue
    )

  def categoryCount(d: Document): CategoryCountRow = CategoryCountRow(d.getString("category"), number(d, "alerts").longValue)

  def trendingLead(d: Document): TrendingLeadRow =
    TrendingLeadRow(
      repo = d.getString("repo"),
      firstTrendingAt = instant(d, "firstTrendingAt"),
      alreadyTrending = d.getBoolean("alreadyTrending"),
      peakAttention = number(d, "peakAttention").longValue,
      alertId = Option(d.getString("alertId")),
      alertStart = Option(d.getDate("alertStart")).map(_.toInstant),
      hoursEarlier = Option(number(d, "hoursEarlier")).map(_.doubleValue)
    )
}
