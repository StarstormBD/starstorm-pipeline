package starstorm.common.config

import java.io.File
import java.time.LocalDate

import scala.util.Try

import com.typesafe.config.{Config, ConfigFactory}

import starstorm.common.model.{SourceName, SpikeRuleName}

/** Reads conf/application.conf into a [[StarStormConfig]] and checks every value, so a typo stops the
  * job at startup with a clear message instead of failing later. Use `StarStormConfig.load()`.
  *
  * Order of precedence: JVM flags (-Dstarstorm.x=…) > environment variables (`${?NAME}` lines) > the file.
  * Secrets (GitHub tokens, the Groq key) are not checked here; the module that needs them checks them.
  */
object ConfigLoader {

  /** Used when the STARSTORM_CONFIG environment variable is not set. Relative to the working directory. */
  val DefaultPath = "conf/application.conf"

  def load(): StarStormConfig = load(sys.env.getOrElse("STARSTORM_CONFIG", DefaultPath))

  def load(path: String): StarStormConfig = {
    val file = new File(path)
    if (!file.isFile)
      throw new IllegalArgumentException(
        s"Config file not found: ${file.getAbsolutePath}. Run from the repo root, or set STARSTORM_CONFIG to its path."
      )
    fromConfig(ConfigFactory.defaultOverrides().withFallback(ConfigFactory.parseFile(file)).resolve())
  }

  /** Builds and checks the config from an already parsed and resolved [[Config]] (useful in tests). */
  def fromConfig(root: Config): StarStormConfig = {
    val c = root.getConfig("starstorm")
    val config = StarStormConfig(
      source = c.getString("source"),
      replay = ReplayConfig(
        date = c.getString("replay.date"),
        speed = c.getInt("replay.speed"),
        dataDir = c.getString("replay.dataDir")
      ),
      kafka = KafkaConfig(bootstrapServers = c.getString("kafka.bootstrapServers")),
      mongo = MongoConfig(uri = c.getString("mongo.uri"), database = c.getString("mongo.database")),
      streaming = StreamingConfig(
        windowMinutes = c.getInt("streaming.windowMinutes"),
        watermarkMinutes = c.getInt("streaming.watermarkMinutes"),
        checkpointDir = c.getString("streaming.checkpointDir"),
        maxRecordsPerBatch = c.getLong("streaming.maxRecordsPerBatch"),
        distinctUsersRsd = c.getDouble("streaming.distinctUsersRsd"),
        top10Epsilon = c.getDouble("streaming.top10Epsilon"),
        top10Delta = c.getDouble("streaming.top10Delta")
      ),
      spike = SpikeConfig(
        rule = c.getString("spike.rule"),
        ratio = c.getDouble("spike.ratio"),
        minScore = c.getLong("spike.minScore"),
        fixedMinScore = c.getLong("spike.fixedMinScore"),
        closeAfterQuietWindows = c.getInt("spike.closeAfterQuietWindows")
      ),
      attention = AttentionConfig(
        windowMinutes = c.getInt("attention.windowMinutes"),
        slideMinutes = c.getInt("attention.slideMinutes"),
        enrichThreshold = c.getLong("attention.enrichThreshold")
      ),
      starFarm = StarFarmConfig(
        minStarsPerHour = c.getInt("starFarm.minStarsPerHour"),
        suspiciousShare = c.getDouble("starFarm.suspiciousShare")
      ),
      enrich = EnrichConfig(
        checker = c.getString("enrich.checker"),
        bloomExpectedRepos = c.getLong("enrich.bloomExpectedRepos"),
        bloomFpp = c.getDouble("enrich.bloomFpp")
      ),
      embed = EmbedConfig(modelDir = c.getString("embed.modelDir"), lshSeed = c.getLong("embed.lshSeed")),
      github = GitHubConfig(tokens = c.getString("github.tokens").split(",").map(_.trim).filter(_.nonEmpty).toList),
      llm = LlmConfig(
        provider = c.getString("llm.provider"),
        model = c.getString("llm.model"),
        apiKey = if (c.hasPath("llm.apiKey")) Some(c.getString("llm.apiKey")).filter(_.nonEmpty) else None
      )
    )
    val problems = check(config)
    if (problems.nonEmpty)
      throw new IllegalArgumentException(problems.mkString("Invalid StarStorm config:\n  - ", "\n  - ", ""))
    config
  }

  /** Every problem found, as "starstorm.key: what is wrong". Empty when the config is valid. */
  def check(c: StarStormConfig): Seq[String] = {
    def oneOf(key: String, value: String, allowed: Set[String]): Option[String] =
      if (allowed(value)) None
      else Some(s"""starstorm.$key = "$value", expected one of ${allowed.toSeq.sorted.mkString(", ")}""")
    def rule(ok: Boolean, message: => String): Option[String] = if (ok) None else Some(message)

    Seq(
      oneOf("source", c.source, SourceName.All),
      rule(Try(LocalDate.parse(c.replay.date)).isSuccess, s"starstorm.replay.date = ${c.replay.date}, expected YYYY-MM-DD"),
      rule(c.replay.speed >= 1 && c.replay.speed <= 50, s"starstorm.replay.speed = ${c.replay.speed}, expected 1 to 50"),
      rule(c.streaming.windowMinutes > 0, "starstorm.streaming.windowMinutes must be > 0"),
      rule(c.streaming.watermarkMinutes >= 0, "starstorm.streaming.watermarkMinutes must be >= 0"),
      rule(c.streaming.maxRecordsPerBatch > 0, "starstorm.streaming.maxRecordsPerBatch must be > 0"),
      // Spark's approx_count_distinct refuses an rsd above 0.39; below 0.01 the sketch grows fast for little gain.
      rule(c.streaming.distinctUsersRsd >= 0.001 && c.streaming.distinctUsersRsd <= 0.39,
        "starstorm.streaming.distinctUsersRsd must be in [0.001, 0.39]"),
      rule(c.streaming.top10Epsilon > 0 && c.streaming.top10Epsilon < 1, "starstorm.streaming.top10Epsilon must be in (0, 1)"),
      rule(c.streaming.top10Delta > 0 && c.streaming.top10Delta < 1, "starstorm.streaming.top10Delta must be in (0, 1)"),
      oneOf("spike.rule", c.spike.rule, SpikeRuleName.All),
      rule(c.spike.ratio > 0, "starstorm.spike.ratio must be > 0"),
      rule(c.spike.minScore > 0, "starstorm.spike.minScore must be > 0"),
      rule(c.spike.fixedMinScore > 0, "starstorm.spike.fixedMinScore must be > 0"),
      rule(c.spike.closeAfterQuietWindows > 0, "starstorm.spike.closeAfterQuietWindows must be > 0"),
      rule(c.attention.windowMinutes > 0 && c.attention.slideMinutes > 0, "starstorm.attention window and slide must be > 0"),
      rule(c.starFarm.minStarsPerHour > 0, "starstorm.starFarm.minStarsPerHour must be > 0"),
      rule(c.starFarm.suspiciousShare > 0 && c.starFarm.suspiciousShare <= 1, "starstorm.starFarm.suspiciousShare must be in (0, 1]"),
      oneOf("enrich.checker", c.enrich.checker, EnrichChecker.All),
      rule(c.enrich.bloomExpectedRepos > 0, "starstorm.enrich.bloomExpectedRepos must be > 0"),
      rule(c.enrich.bloomFpp > 0 && c.enrich.bloomFpp < 1, "starstorm.enrich.bloomFpp must be in (0, 1)"),
      rule(c.embed.modelDir.trim.nonEmpty, "starstorm.embed.modelDir must not be empty"),
      oneOf("llm.provider", c.llm.provider, LlmProvider.All)
    ).flatten
  }
}
