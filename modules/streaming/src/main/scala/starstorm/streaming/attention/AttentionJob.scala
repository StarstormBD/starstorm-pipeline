package starstorm.streaming.attention

import java.nio.file.Paths

import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.streaming.windows.{EventStream, WindowsJob}

/** Q3, the enrichment queue (F5, STA-17; ERD §6.1): `github-events` → clean → each repo's attention over the
  * last hour, every 5 minutes → `repos-to-enrich` with reason `attention` when it reaches
  * `starstorm.attention.enrichThreshold` (10).
  *
  * {{{
  *   sbt "streaming/runMain starstorm.streaming.attention.AttentionJob"   from the repo root, against localhost
  *   docker compose --profile pipeline up -d q3-attention                  in Docker (spark-submit)
  * }}}
  *
  * Cleaning is Q1's ([[EventStream.clean]]): no bots, each event id once, the same watermark. One streaming
  * query with its own checkpoint (`<checkpointDir>/q3-attention`), so a restart resumes where it stopped.
  * Kafka output is at-least-once: after a crash a request can be sent twice, which the enricher ignores.
  *
  * Alerted repos are sent to `repos-to-enrich` by Q2 (STA-18), which knows about alerts.
  */
object AttentionJob {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    val spark  = WindowsJob.session("q3-attention")
    try {
      val events = EventStream.clean(
        AttentionScores.starsAndForks(EventStream.read(spark, config.kafka.bootstrapServers, config.streaming.maxRecordsPerBatch)),
        config.streaming.watermarkMinutes
      )
      val requests = AttentionScores.requests(
        events,
        config.attention.windowMinutes,
        config.attention.slideMinutes,
        config.attention.enrichThreshold
      )
      val checkpoint = Paths.get(config.streaming.checkpointDir).resolve("q3-attention")
      val query = WindowsJob.startEnrichRequests(requests.toDF(), "q3-attention", config.kafka.bootstrapServers, checkpoint.toString)
      log.info(
        s"Q3 running: attention over ${config.attention.windowMinutes} minutes every ${config.attention.slideMinutes} " +
          s"minutes, threshold ${config.attention.enrichThreshold}, checkpoint in ${checkpoint.toAbsolutePath}"
      )
      query.awaitTermination()
    } finally spark.stop()
  }
}
