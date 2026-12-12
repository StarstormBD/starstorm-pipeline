package starstorm.batch.eval

import java.io.{BufferedReader, BufferedWriter, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.security.MessageDigest
import java.time.{Instant, LocalDate}

import scala.collection.JavaConverters._
import scala.util.hashing.MurmurHash3

import io.circe.Json
import io.circe.parser.parse
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, row_number}
import org.slf4j.LoggerFactory

import starstorm.batch.baselines.GhArchive
import starstorm.common.config.StarStormConfig
import starstorm.common.model.RepoToEnrich
import starstorm.streaming.windows.{EventStream, WindowCounts, WindowsJob}

/** One repo of the LSH evaluation corpus (F12, STA-13).
  *
  * @param order       position in the stratified order (0, 1, 2…); the first `n` rows are the `n`-repo dataset
  * @param day         the stratum: UTC day of the repo's last description-only request
  * @param at          time of that request (its CreateEvent)
  * @param description that request's description, as Q1 forwards it (not trimmed)
  */
final case class CorpusRow(order: Int, repo: String, day: String, at: Instant, description: String)

/** The first line of `corpus.jsonl`: how the corpus was made and its per-day sizes. */
final case class CorpusHeader(from: String, to: String, seed: Int, count: Int, days: Map[String, Int])

/** Builds the corpus for the LSH accuracy runs (F12, STA-13; ERD §7) from the replayed GH Archive days.
  *
  * {{{
  *   sbt --java-home <JDK 21> "batch/runMain starstorm.batch.eval.LshCorpus --from=2025-03-10 --to=2025-03-12"
  * }}}
  *
  * '''Which repos.''' Exactly the repos Q1 would send to the enricher as `description_only` (searchable from
  * their description with no GitHub call), using Q1's own code: [[GhArchive.read]] on every hour file of the
  * days, then [[EventStream.clean]] (no bots, each event id once), then [[WindowCounts.newRepoRequests]]
  * (a CreateEvent of a repository with a non-blank description). A repo with several requests keeps its
  * '''last''' one (by time, then description), because the enricher overwrites the description of a repo it
  * has not fetched.
  *
  * '''An approximation of what `repos` would hold''', not a copy of it:
  *  - a repo the enricher fetches from GitHub (attention or alert) is embedded from its README in production
  *    and later description-only messages are ignored; which repos are fetched depends on Q3, Q2 and the
  *    GitHub API, none of which GH Archive records, so the corpus embeds every repo from its description;
  *  - for a repo with several requests whose descriptions differ (1,760 of 145,588 on 10–12 March 2025), the
  *    one production keeps depends on the order the enricher reads them; Q1 doesn't sort within a micro-batch,
  *    so the corpus takes the latest by event time.
  *
  * '''Order.''' Stratified by day, reproducible from `seed`: within each day repos are ranked by
  * `(MurmurHash3.stringHash(repo, seed), repo)`; rank `r` of `N_d` gets the key `(r + 0.5) / N_d`; all days
  * are merged by `(key, day, repo)`. Any prefix then holds each day in proportion to its size (±1), and a
  * smaller dataset is always a prefix of a larger one (20k ⊂ 100k).
  *
  * '''Output''' `data/eval/lsh/corpus.jsonl` (gitignored): a header line, then one JSON row per repo in order.
  * An existing file is never replaced unless `--force` is given.
  */
object LshCorpus {

  private val log = LoggerFactory.getLogger(getClass)

  /** The fixed seed of the stratified order (the corpus seed; the header's `seed`). Unrelated to the LSH
    * hyperplanes, which come from `embed.lshSeed` (20261207).
    */
  val SampleSeed = 20261211

  val DefaultOut: Path = Paths.get("data/eval/lsh/corpus.jsonl")

  private val Kind    = "starstorm-lsh-corpus"
  private val Version = 1

  final case class Options(
      from: LocalDate = LocalDate.parse("2025-03-10"),
      to: LocalDate = LocalDate.parse("2025-03-12"),
      seed: Int = SampleSeed,
      out: Path = DefaultOut,
      dataDir: Option[Path] = None,
      force: Boolean = false
  )

  def main(args: Array[String]): Unit = {
    val options = parseArgs(args.toSeq)
    val config  = StarStormConfig.load()
    val files   = hourFiles(options.dataDir.getOrElse(Paths.get(config.replay.dataDir)), options.from, options.to)
    refuseOverwrite(options.out, options.force)
    val spark = WindowsJob.session("lsh-corpus")
    try {
      val started = System.nanoTime()
      val latest  = lastRequests(requests(spark, files.map(_.toString)))
      val rows    = stratifiedOrder(latest, options.seed)
      val header  = headerOf(options, rows)
      write(options.out, header, rows, options.force)
      log.info(
        s"Wrote ${rows.size} repos to ${options.out} in ${math.round((System.nanoTime() - started) / 1e9)} s; " +
          s"per day: ${header.days.toSeq.sorted.map { case (d, n) => s"$d $n" }.mkString(", ")}"
      )
    } finally spark.stop()
  }

  def parseArgs(args: Seq[String]): Options =
    args.foldLeft(Options()) {
      case (o, a) if a.startsWith("--from=")     => o.copy(from = LocalDate.parse(a.stripPrefix("--from=")))
      case (o, a) if a.startsWith("--to=")       => o.copy(to = LocalDate.parse(a.stripPrefix("--to=")))
      case (o, a) if a.startsWith("--seed=")     => o.copy(seed = a.stripPrefix("--seed=").toInt)
      case (o, a) if a.startsWith("--out=")      => o.copy(out = Paths.get(a.stripPrefix("--out=")))
      case (o, a) if a.startsWith("--data-dir=") => o.copy(dataDir = Some(Paths.get(a.stripPrefix("--data-dir="))))
      case (o, "--force")                        => o.copy(force = true)
      case (_, a) => throw new IllegalArgumentException(s"Unknown argument $a; expected --from=, --to=, --seed=, --out=, --data-dir=, --force")
    }

  /** Every hour file of the days `from` to `to` (`<day>-0.json.gz` … `-23`). All 24 per day must be there:
    * a missing hour would silently shrink the corpus.
    */
  def hourFiles(dataDir: Path, from: LocalDate, to: LocalDate): Seq[Path] = {
    require(!to.isBefore(from), s"--to ($to) is before --from ($from)")
    val days  = Iterator.iterate(from)(_.plusDays(1)).takeWhile(!_.isAfter(to)).toSeq
    val files = for (d <- days; h <- 0 until 24) yield dataDir.resolve(s"$d-$h.json.gz")
    val missing = files.filterNot(f => Files.isRegularFile(f))
    require(
      missing.isEmpty,
      s"${missing.size} of ${files.size} hour files missing in ${dataDir.toAbsolutePath} (e.g. ${missing.take(3).map(_.getFileName).mkString(", ")}). " +
        s"Download them with: bash scripts/download-data.sh ${days.mkString(" ")}"
    )
    files
  }

  /** Q1's description-only requests, with Q1's own code. */
  def requests(spark: SparkSession, files: Seq[String]): Dataset[RepoToEnrich] =
    WindowCounts.newRepoRequests(EventStream.clean(GhArchive.read(spark, files), watermarkMinutes = 0))

  /** One request per repo: the last by time, then description (Z to A), so the choice never depends on Spark's
    * order. Collected to the driver (about 150k rows for three days).
    */
  def lastRequests(requests: Dataset[RepoToEnrich]): Seq[RepoToEnrich] = {
    import requests.sparkSession.implicits._
    val latestFirst = Window.partitionBy("repo").orderBy(col("at").desc, col("description").desc)
    requests
      .withColumn("rank", row_number().over(latestFirst))
      .where(col("rank") === 1)
      .drop("rank")
      .as[RepoToEnrich]
      .collect()
      .toSeq
  }

  /** The stratified order described on [[LshCorpus]]. Each request must have a description and a time. */
  def stratifiedOrder(latest: Seq[RepoToEnrich], seed: Int): Vector[CorpusRow] = {
    require(latest.map(_.repo).distinct.size == latest.size, "one request per repo expected")
    val keyed = latest
      .map(r => (r, dayOf(r.at)))
      .groupBy(_._2)
      .toSeq
      .flatMap { case (day, inDay) =>
        val ranked = inDay.map(_._1).sortBy(r => (MurmurHash3.stringHash(r.repo, seed), r.repo))
        val size   = ranked.size.toDouble
        ranked.zipWithIndex.map { case (r, rank) => ((rank + 0.5) / size, day, r) }
      }
    keyed
      .sortBy { case (key, day, r) => (key, day, r.repo) }
      .zipWithIndex
      .map { case ((_, day, r), order) =>
        CorpusRow(order, r.repo, day, r.at, r.description.getOrElse(throw new IllegalArgumentException(s"${r.repo} has no description")))
      }
      .toVector
  }

  /** The number of rows of each day among the first `n` (all rows when `n` is larger). */
  def daysIn(rows: Seq[CorpusRow], n: Int): Map[String, Int] =
    rows.take(n).groupBy(_.day).map { case (d, rs) => d -> rs.size }

  def headerOf(o: Options, rows: Seq[CorpusRow]): CorpusHeader =
    CorpusHeader(o.from.toString, o.to.toString, o.seed, rows.size, daysIn(rows, rows.size))

  /** Fails if `out` exists and `force` is not set, so a corpus is never replaced by accident. */
  def refuseOverwrite(out: Path, force: Boolean): Unit =
    if (Files.exists(out) && !force)
      throw new IllegalStateException(s"$out already exists; pass --force to replace it (embeddings made from it then no longer match)")

  /** Writes header and rows to `out`, through a `.part` file renamed at the end. */
  def write(out: Path, header: CorpusHeader, rows: Seq[CorpusRow], force: Boolean): Unit = {
    refuseOverwrite(out, force)
    require(header.count == rows.size, s"header says ${header.count} rows, there are ${rows.size}")
    Option(out.toAbsolutePath.getParent).foreach(p => Files.createDirectories(p))
    val part = out.resolveSibling(out.getFileName.toString + ".part")
    val w: BufferedWriter = Files.newBufferedWriter(part, StandardCharsets.UTF_8)
    try {
      w.write(headerJson(header).noSpaces)
      w.newLine()
      rows.foreach { r =>
        w.write(rowJson(r).noSpaces)
        w.newLine()
      }
    } finally w.close()
    Files.move(part, out, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
  }

  /** Reads a corpus file and checks it: header kind and version, rows numbered 0, 1, 2…, the per-day counts
    * and the total as the header says.
    */
  def read(path: Path): (CorpusHeader, Vector[CorpusRow]) = {
    require(Files.isRegularFile(path), s"no corpus at ${path.toAbsolutePath}; build it with LshCorpus first")
    val r: BufferedReader = Files.newBufferedReader(path, StandardCharsets.UTF_8)
    try {
      val header = parseHeader(Option(r.readLine()).getOrElse(throw new IllegalArgumentException(s"$path is empty")))
      val rows   = r.lines().iterator().asScala.zipWithIndex.map { case (line, i) => parseRow(line, i) }.toVector
      require(rows.size == header.count, s"$path: header says ${header.count} rows, found ${rows.size}")
      require(daysIn(rows, rows.size) == header.days, s"$path: per-day counts differ from the header")
      (header, rows)
    } finally r.close()
  }

  /** SHA-256 of a file, lowercase hex: ties embeddings to the exact corpus they were made from. */
  def sha256(path: Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val in: InputStream = Files.newInputStream(path)
    try {
      val buf = new Array[Byte](1 << 16)
      Iterator.continually(in.read(buf)).takeWhile(_ != -1).foreach(n => digest.update(buf, 0, n))
    } finally in.close()
    digest.digest().map(b => f"$b%02x").mkString
  }

  private def dayOf(at: Instant): String = at.toString.take(10) // UTC date of an Instant: "2025-03-10T…"

  private def headerJson(h: CorpusHeader): Json = Json.obj(
    "kind"    -> Json.fromString(Kind),
    "version" -> Json.fromInt(Version),
    "from"    -> Json.fromString(h.from),
    "to"      -> Json.fromString(h.to),
    "seed"    -> Json.fromInt(h.seed),
    "count"   -> Json.fromInt(h.count),
    "days"    -> Json.obj(h.days.toSeq.sorted.map { case (d, n) => d -> Json.fromInt(n) }: _*),
    "rule" -> Json.fromString(
      "Q1 description_only requests (GhArchive.read, EventStream.clean, WindowCounts.newRepoRequests); " +
        "last request per repo by (at desc, description desc); stratified by day of that request"
    )
  )

  private def rowJson(r: CorpusRow): Json = Json.obj(
    "order"       -> Json.fromInt(r.order),
    "repo"        -> Json.fromString(r.repo),
    "day"         -> Json.fromString(r.day),
    "at"          -> Json.fromString(r.at.toString),
    "description" -> Json.fromString(r.description)
  )

  private def parseHeader(line: String): CorpusHeader = {
    val c = parse(line).fold(e => throw new IllegalArgumentException(s"corpus header is not JSON: ${e.message}"), _.hcursor)
    def field[A: io.circe.Decoder](name: String): A =
      c.get[A](name).fold(_ => throw new IllegalArgumentException(s"corpus header has no valid '$name'"), identity)
    require(field[String]("kind") == Kind, s"not an LSH corpus (kind ${field[String]("kind")})")
    require(field[Int]("version") == Version, s"corpus version ${field[Int]("version")}, expected $Version")
    CorpusHeader(field[String]("from"), field[String]("to"), field[Int]("seed"), field[Int]("count"), field[Map[String, Int]]("days"))
  }

  private def parseRow(line: String, expectedOrder: Int): CorpusRow = {
    val c = parse(line).fold(e => throw new IllegalArgumentException(s"corpus row $expectedOrder is not JSON: ${e.message}"), _.hcursor)
    def field[A: io.circe.Decoder](name: String): A =
      c.get[A](name).fold(_ => throw new IllegalArgumentException(s"corpus row $expectedOrder has no valid '$name'"), identity)
    val row = CorpusRow(field[Int]("order"), field[String]("repo"), field[String]("day"), Instant.parse(field[String]("at")), field[String]("description"))
    require(row.order == expectedOrder, s"corpus row $expectedOrder has order ${row.order}")
    row
  }
}
