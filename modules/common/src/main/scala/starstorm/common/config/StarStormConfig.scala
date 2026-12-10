package starstorm.common.config

/** The shape of the `starstorm` section of conf/application.conf: one case class per section.
  * Each field maps to the key `starstorm.<section>.<field>`, e.g. `spike.rule` is `starstorm.spike.rule`.
  *
  * Values and defaults live only in conf/application.conf (with environment overrides). Load and check
  * them with `StarStormConfig.load()` ([[ConfigLoader]]). Secrets (GitHub tokens, the LLM key) come from
  * `.env`, never from git. Initial values are listed in documents/contracts.md.
  *
  * @param source which event source the producer uses: [[starstorm.common.model.SourceName]] ("replay" or "live")
  */
final case class StarStormConfig(
    source: String,
    replay: ReplayConfig,
    kafka: KafkaConfig,
    mongo: MongoConfig,
    streaming: StreamingConfig,
    spike: SpikeConfig,
    attention: AttentionConfig,
    starFarm: StarFarmConfig,
    enrich: EnrichConfig,
    embed: EmbedConfig,
    github: GitHubConfig,
    llm: LlmConfig
)

object StarStormConfig {

  /** Loads and checks conf/application.conf (or the file in $STARSTORM_CONFIG). Fails fast on a bad value. */
  def load(): StarStormConfig = ConfigLoader.load()
}

/** Test replay (F1). `speed` S replays one GitHub hour in 60/S minutes. */
final case class ReplayConfig(date: String, speed: Int, dataDir: String)

final case class KafkaConfig(bootstrapServers: String)

final case class MongoConfig(uri: String, database: String)

/** Event-time windows shared by Q1, Q2 and Q3. `maxRecordsPerBatch`: most Kafka records read per micro-batch.
  *
  * @param distinctUsersRsd Q1's HyperLogLog++ relative standard deviation for distinct users per window (STA-15)
  * @param top10Epsilon     Q1's Count-Min Sketch ε for the top 10: width = ⌈e / ε⌉ (STA-16)
  * @param top10Delta       Q1's Count-Min Sketch δ for the top 10: depth = ⌈ln(1 / δ)⌉ (STA-16)
  */
final case class StreamingConfig(
    windowMinutes: Int,
    watermarkMinutes: Int,
    checkpointDir: String,
    maxRecordsPerBatch: Long,
    distinctUsersRsd: Double,
    top10Epsilon: Double,
    top10Delta: Double
)

/** Spike rule (F4). `rule` is [[starstorm.common.model.SpikeRuleName]] ("baseline" or "fixed"). */
final case class SpikeConfig(
    rule: String,
    ratio: Double,
    minScore: Long,
    fixedMinScore: Long,
    closeAfterQuietWindows: Int
)

/** 1-hour attention score (F5): a repo goes to `repos-to-enrich` when its score reaches `enrichThreshold`. */
final case class AttentionConfig(windowMinutes: Int, slideMinutes: Int, enrichThreshold: Long)

/** Star-farm accounts (F11): `minStarsPerHour` stars within one hour makes an account a star farm. */
final case class StarFarmConfig(minStarsPerHour: Int, suspiciousShare: Double)

/** The enricher's "already enriched?" check: [[EnrichChecker]] ("exact" or "bloom"), and the Bloom filter size. */
final case class EnrichConfig(checker: String, bloomExpectedRepos: Long, bloomFpp: Double)

/** The enricher's embeddings and LSH (F12).
  *
  * @param modelDir folder with all-MiniLM-L6-v2's `model.onnx` and `tokenizer.json` (`scripts/download-model.sh`)
  * @param lshSeed  seed of the random hyperplanes, used only when `lsh_config` is created; after that the stored
  *                 hyperplanes are used, whatever this says, so band keys never change
  */
final case class EmbedConfig(modelDir: String, lshSeed: Long)

/** GitHub REST API. One or more tokens, from `.env`. */
final case class GitHubConfig(tokens: Seq[String])

/** LLM explainer (F10): [[LlmProvider]] ("groq" or "noop"). `apiKey` comes from `.env`. */
final case class LlmConfig(provider: String, model: String, apiKey: Option[String])

/** Values of [[EnrichConfig.checker]]. */
object EnrichChecker {
  val Exact = "exact"
  val Bloom = "bloom"

  val All: Set[String] = Set(Exact, Bloom)
}

/** Values of [[LlmConfig.provider]]. */
object LlmProvider {
  val Groq = "groq"
  val Noop = "noop" // alerts without a reason

  val All: Set[String] = Set(Groq, Noop)
}
