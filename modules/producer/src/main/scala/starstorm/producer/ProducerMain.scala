package starstorm.producer

import java.nio.file.Paths
import java.time.LocalDate
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients}
import org.slf4j.LoggerFactory

import starstorm.common.config.{MongoConfig, StarStormConfig}
import starstorm.common.kafka.Topics
import starstorm.common.model.SourceName
import starstorm.producer.source.{EventSource, GhArchiveLiveSource, HttpHourDownloader, ReplaySource}

/** The producer (F1, F13): GH Archive → trimmed events → Kafka topic `github-events`.
  *
  * {{{
  *   sbt producer/run                                         from the repo root, against localhost
  *   docker compose --profile pipeline up -d producer         in Docker
  * }}}
  *
  * Source and speed come only from conf/application.conf or its environment overrides
  * (`STARSTORM_SOURCE`, `STARSTORM_REPLAY_SPEED`, …), read once at start (FR-001).
  *
  * Exit code 0 when the replay is finished, 1 on an error. docker-compose restarts the producer only on
  * an error (`restart: on-failure`), so a finished replay is not sent a second time. Live mode never
  * finishes: it runs until it is stopped (Ctrl+C, `docker compose stop`) or fails, and after a restart it
  * goes on from the last hour it sent (`status.lastFile`).
  */
object ProducerMain {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val ok =
      try { run(); true }
      catch {
        case NonFatal(e) =>
          log.error(s"Producer stopped: ${e.getMessage}", e)
          false
      }
    sys.exit(if (ok) 0 else 1)
  }

  def run(): Unit = {
    val config = StarStormConfig.load()

    KafkaPublisher.checkTopic(config.kafka.bootstrapServers, Topics.GithubEvents)
    val publisher = new KafkaPublisher(config.kafka.bootstrapServers, Topics.GithubEvents)
    // The producer's one MongoDB client: created here, shared by everything that uses MongoDB
    // (today only the status), and closed here at the end.
    val mongo   = mongoClient(config.mongo)
    val status  = new StatusWriter(mongo.getDatabase(config.mongo.database))
    val dataDir = Paths.get(config.replay.dataDir)

    // The one place where the event source is chosen (constructor injection, ERD §6.4).
    val (source, speed, lastFile) = config.source match {
      case SourceName.Replay =>
        val replay = new ReplaySource(LocalDate.parse(config.replay.date), config.replay.speed, dataDir)
        (replay: EventSource, Some(config.replay.speed), None)
      case SourceName.Live =>
        // Read before the sink writes this run's first status over it.
        val resumeAfter = status.lastLiveFile()
        (new GhArchiveLiveSource(dataDir, new HttpHourDownloader(), resumeAfter): EventSource, None, resumeAfter)
    }
    val sink = new ProducerSink(publisher, status, config.source, speed, initialLastFile = lastFile)

    // On Ctrl+C or `docker compose stop`: send what is buffered and record how far the replay got.
    val finished = new AtomicBoolean(false)
    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      if (!finished.get()) {
        log.info(s"Stopping: ${sink.eventsSent} events sent; flushing Kafka and writing the status")
        try publisher.close()
        finally {
          sink.writeStatus()
          mongo.close()
        }
      }
    }))

    try {
      sink.start()
      source.run(sink)
      log.info(s"Done: ${sink.eventsSent} events sent to ${Topics.GithubEvents.name}")
    } finally {
      finished.set(true)
      publisher.close()
      mongo.close()
    }
  }

  /** A `MongoClient` is thread-safe and keeps its own pool of connections, so one per program is enough. */
  private def mongoClient(config: MongoConfig): MongoClient =
    MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(config.uri))
        // Give up after 5 s instead of the default 30 s if MongoDB is down, so the replay isn't held up long.
        .applyToClusterSettings(b => { b.serverSelectionTimeout(5, TimeUnit.SECONDS); () })
        .build()
    )
}
