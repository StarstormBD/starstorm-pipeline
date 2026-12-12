package starstorm.batch.eval

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.{Instant, LocalDate}

import scala.collection.mutable
import scala.io.Source
import scala.util.hashing.MurmurHash3

import starstorm.common.lsh.LshIndex
import starstorm.common.model.{LshConfigDoc, Structure}

/** Accuracy of the LSH candidate search behind semantic search and similar repos (STA-13; FR-014, SC-003,
  * ERD §7, §8): LSH candidates re-ranked by exact cosine, against exact cosine over every repo. Registered
  * as [[LshExperiment20k]] and [[LshExperiment100k]].
  *
  * '''Data''' (`data/eval/lsh/`, gitignored), made beforehand and only read here:
  *  - `corpus.jsonl` from [[LshCorpus]]: Q1's description-only repos of 10–12 March 2025 in a stratified,
  *    reproducible order (an approximation of `repos`: see [[LshCorpus]]);
  *  - `embeddings.bin` and `queries.bin` from the enricher's `EmbedCorpus`: all-MiniLM-L6-v2 embeddings of
  *    the first 100,000 corpus repos and of the 20 written queries ([[LshExperiment.writtenQueries]]).
  *
  * '''Not in [[Experiments.All]]''': a plain accuracy run (`batch-eval`) has neither these files nor the
  * memory (about 8 GB for 100k). Run it on its own, into any `eval_runs`:
  * {{{
  *   sbt --java-home <JDK 21> 'set batch / run / javaOptions += "-Xmx8g"' \
  *     "batch/runMain starstorm.batch.eval.LshExperiment --date=2025-03-12 --repeats=3"
  * }}}
  *
  * '''Params''' identify the dataset: `n`, the layout, `queries`, and the corpus (`corpus_from`, `corpus_to`,
  * `seed` and `days_<date>`, the repos of each day among the first `n` rows). The `seed` param is the corpus
  * order's seed ([[LshCorpus.SampleSeed]], 20261211), as the corpus header stores it; it is not the LSH seed. They are fixed per size, so a run
  * checks the files against them ([[state]]): a corpus of other dates, another seed, or other day counts is
  * refused, never stored under these settings.
  *
  * The `n`-repo dataset is the first `n` corpus rows, so 20k ⊂ 100k and both cover all three days. With fewer
  * than `n` embedded repos the experiment fails; it never runs on a smaller set.
  *
  * '''Queries.''' The main set is 1,000 corpus repos (similar-repos lookups, the repo itself excluded), drawn
  * reproducibly from the first 20,000 rows, so the same 1,000 are asked on both sizes. The 20 written queries
  * (free-text search) are scored separately (`recall_written`).
  *
  * '''Seeds''' (three, unrelated):
  *  - corpus order: [[LshCorpus.SampleSeed]] (20261211), in the corpus header and in `params` as `seed`;
  *  - main queries: [[LshExperiment.QuerySeed]] (20261212), in `extraMetrics` as `query_seed`;
  *  - hyperplanes: the production `embed.lshSeed` from `conf/application.conf` (20261207), in `extraMetrics`
  *    as `lsh_seed`. It is the only seed the hyperplanes come from.
  *
  * '''Settings''': 4, 8 and 12 bits per band from the production hyperplanes (`LshIndex.create` with
  * `embed.lshSeed`, the planes the enricher stores in `lsh_config`), in their order: 32 × 4 and 16 × 8 use all
  * 128 (16 × 8 is the production setting), 10 × 12 uses the first 120 (planes 120–127 unused). Production
  * code and its setting are not changed: each layout is an in-memory copy built with [[LshIndex.fromDoc]].
  *
  * '''Both sides''' rank by exact cosine `dot / (|a| |b|)`, best first, equal scores by repo name (A to Z),
  * top 10, as the contract's Search section says. Exact: every repo. Approximate: repos sharing at least one
  * band key with the query. `error` = mean recall@10 over the 1,000 main queries ([[Errors.recallAtK]]).
  *
  * '''Time.''' Not timed ([[prepare]]): reading the files, the samples, and each setting's band keys and
  * bucket index (that work happens when repos are stored, not at query time; reported as `build_ms`).
  * Timed: answering all 1,020 queries; the runner keeps the median of its repeats. Per query, `approx` also
  * times each of the 1,000 main queries and keeps that repeat's p50 and p95; `query_ms_p50` and
  * `query_ms_p95` are the medians of those values over the repeats.
  *
  * '''Memory''' ([[Memory.estimate]]): exact = the vector table (embeddings, norms, names); approximate =
  * the same table + the bucket index + the hyperplanes. `index_bytes` is the bucket index alone.
  *
  * @param n               repos in the dataset
  * @param expectedDays    repos per day (`yyyy-MM-dd`) among the first `n` corpus rows; they sum to `n`
  * @param from            first day of the corpus
  * @param to              last day of the corpus
  * @param corpusSeed      the corpus order's seed ([[LshCorpus.SampleSeed]]); stored as the `seed` param. Not the
  *                        LSH seed: the hyperplanes always come from `embed.lshSeed`
  * @param dir             where `corpus.jsonl`, `embeddings.bin` and `queries.bin` are
  * @param pool            the main queries are drawn from the first `pool` repos (20,000: in both sizes)
  * @param queryCount      main queries (1,000)
  * @param expectedQueries the written queries the query embeddings must be of
  * @param layouts         (bits per band, bands) to evaluate: [[LshExperiment.Layouts]] for the registered
  *                        experiments, [[LshExperiment.CandidateLayouts]] for [[LshCandidateExperiment]]
  */
class LshExperiment(
    val n: Int,
    val expectedDays: Map[String, Int],
    from: LocalDate = LshExperiment.CorpusFrom,
    to: LocalDate = LshExperiment.CorpusTo,
    corpusSeed: Int = LshCorpus.SampleSeed,
    dir: Path = LshExperiment.DefaultDir,
    pool: Int = LshExperiment.QueryPool,
    queryCount: Int = LshExperiment.MainQueries,
    expectedQueries: () => Seq[String] = () => LshExperiment.writtenQueries(),
    val layouts: Seq[(Int, Int)] = LshExperiment.Layouts
) extends Experiment {
  import LshExperiment._

  require(n >= pool, s"n must be at least $pool (the main queries are drawn from the first $pool repos), was $n")
  require(!to.isBefore(from), s"corpus ends ($to) before it starts ($from)")
  require(layouts.nonEmpty && layouts.distinct.size == layouts.size, s"layouts must be distinct and not empty: $layouts")
  require(
    layouts.forall { case (bits, bands) => bits > 0 && bands > 0 && bits * bands <= ProductionBands * ProductionRowsPerBand },
    s"every layout must fit in the ${ProductionBands * ProductionRowsPerBand} production hyperplanes: $layouts"
  )
  require(expectedDays.values.sum == n, s"the day counts ${expectedDays.toSeq.sorted.mkString(", ")} must sum to n = $n")
  require(
    expectedDays.keys.forall(d => scala.util.Try(LocalDate.parse(d)).toOption.exists(day => !day.isBefore(from) && !day.isAfter(to))),
    s"day counts for days outside $from to $to: ${expectedDays.keys.toSeq.sorted.mkString(", ")}"
  )

  type Answer = LshAnswer

  val structure: String = Structure.Lsh

  val settings: Seq[Map[String, Double]] = layouts.map { case (bits, bands) =>
    Map(
      "n"           -> n.toDouble,
      "bitsPerBand" -> bits.toDouble,
      "bands"       -> bands.toDouble,
      "planes"      -> (bits * bands).toDouble,
      "queries"     -> queryCount.toDouble,
      "seed"        -> corpusSeed.toDouble, // the corpus order's seed, not the LSH seed (that is lsh_seed)
      "corpus_from" -> dateNumber(from),
      "corpus_to"   -> dateNumber(to)
    ) ++ expectedDays.map { case (day, count) => s"days_$day" -> count.toDouble }
  }

  override def prepare(ctx: EvalContext): Unit = {
    val s = state(ctx)
    s.latency.values.foreach(_.clear()) // a fresh run: only this run's repeats count
  }

  def exact(ctx: EvalContext): Measured[Answer] = {
    val s = state(ctx)
    val t   = s.table
    val all = Array.range(0, t.size) // every repo is compared
    val main    = s.sources.map(q => t.names(t.topK(t.vectors(q), t.norms(q), all, exclude = q)))
    val written = s.data.queries.indices.toArray.map(i => t.names(t.topK(s.data.queries(i), s.data.queryNorms(i), all, exclude = -1)))
    Measured(new LshAnswer(main, written, Array.emptyIntArray, Vector.empty, Map.empty), s.tableBytes)
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    val s        = state(ctx)
    val layout   = (params("bitsPerBand").toInt, params("bands").toInt)
    val prepared = s.prepared.getOrElse(layout, throw new IllegalArgumentException(s"no prepared layout $layout"))
    val t        = s.table
    val lookup   = new CandidateLookup(t.size)
    val times    = new Array[Double](s.sources.length)
    val counts   = new Array[Int](s.sources.length)
    val main = s.sources.zipWithIndex.map { case (q, i) =>
      val started    = System.nanoTime()
      val candidates = lookup.candidates(prepared, t.vectors(q), exclude = q)
      val top        = t.topK(t.vectors(q), t.norms(q), candidates, exclude = q)
      times(i) = (System.nanoTime() - started) / 1e6
      counts(i) = candidates.length
      t.names(top)
    }
    val written = s.data.queries.indices.toArray.map { i =>
      t.names(t.topK(s.data.queries(i), s.data.queryNorms(i), lookup.candidates(prepared, s.data.queries(i), exclude = -1), exclude = -1))
    }
    val sorted = times.sorted.toIndexedSeq
    val buffer = s.latency(layout)
    buffer += ((Errors.percentile(sorted, 0.50), Errors.percentile(sorted, 0.95)))
    val info = Map(
      "build_ms"       -> prepared.buildMs.toDouble,
      "index_bytes"    -> prepared.indexBytes.toDouble,
      "lsh_seed"       -> ctx.config.embed.lshSeed.toDouble,
      "query_seed"     -> QuerySeed.toDouble,
      "corpus_repos"   -> s.data.header.count.toDouble
    )
    Measured(new LshAnswer(main, written, counts, buffer.toVector, info), s.tableBytes + prepared.indexBytes + Memory.estimate(prepared.index))
  }

  def score(approx: Answer, exact: Answer): Score = {
    require(approx.main.length == exact.main.length && approx.written.length == exact.written.length, "both sides must answer the same queries")
    val recalls = approx.main.indices.map(i => Errors.recallAtK(approx.main(i), exact.main(i)))
    val written = approx.written.indices.map(i => Errors.recallAtK(approx.written(i), exact.written(i)))
    val base    = Score.ofMean(recalls)
    Score(
      error = base.error,
      extraMetrics = base.extraMetrics ++ approx.info ++ Map(
        "recall_min"      -> recalls.min,
        "recall_written"  -> written.sum / written.size,
        "n_written"       -> written.size.toDouble,
        "query_ms_p50"    -> medianOf(approx.latency.map(_._1)),
        "query_ms_p95"    -> medianOf(approx.latency.map(_._2)),
        "latency_repeats" -> approx.latency.size.toDouble,
        "candidates_mean" -> approx.candidates.map(_.toDouble).sum / approx.candidates.length,
        "candidate_share" -> approx.candidates.map(_.toDouble).sum / approx.candidates.length / (n - 1),
        "queries_empty"   -> approx.candidates.count(_ == 0).toDouble
      )
    )
  }

  /** This size's prepared state, built once per context (the files are read once for both sizes). */
  def state(ctx: EvalContext): SizeState =
    ctx.memo(s"lsh.n.$n.$dir.${layouts.map { case (bits, bands) => s"${bands}x$bits" }.mkString(",")}") {
      val data = ctx.memo(s"lsh.data.$dir")(LshData.load(dir, expectedQueries()))
      LshData.checkCorpus(data.header, from, to, corpusSeed)
      val s = SizeState.build(data, n, ctx.config.embed.lshSeed, pool, queryCount, layouts) // hyperplanes: the production seed
      LshData.checkDays(s.days, expectedDays, n)
      s
    }
}

/** The 20,000-repo dataset. Day counts as the corpus of 10–12 March 2025 with corpus seed 20261211 gives them. */
object LshExperiment20k extends LshExperiment(20000, LshExperiment.Days20k)

/** The 100,000-repo dataset (same corpus). */
object LshExperiment100k extends LshExperiment(100000, LshExperiment.Days100k)

/** Evaluation only: layouts the team considers instead of production's 16 × 8 ([[LshExperiment.CandidateLayouts]],
  * now 21 × 6 on the first 126 production hyperplanes), on the same two datasets, queries and files. Run on its
  * own, so the registered layouts' `eval_runs` documents are neither rerun nor replaced (the candidates' params,
  * and so their `_id`s, differ):
  * {{{
  *   sbt --java-home <JDK 21> 'set batch / run / javaOptions += "-Xmx8g"' \
  *     "batch/runMain starstorm.batch.eval.LshCandidateExperiment --date=2025-03-12 --repeats=3"
  * }}}
  * Nothing here changes production: `lsh_config`, the stored `lshBands` and the enricher keep 16 × 8.
  */
object LshCandidateExperiment {

  lazy val Registered: Seq[LshExperiment] = Seq(
    new LshExperiment(20000, LshExperiment.Days20k, layouts = LshExperiment.CandidateLayouts),
    new LshExperiment(100000, LshExperiment.Days100k, layouts = LshExperiment.CandidateLayouts)
  )

  def main(args: Array[String]): Unit = EvalRunner.runJob(args, Registered)
}

object LshExperiment {

  val DefaultDir: Path = Paths.get("data/eval/lsh")

  /** The corpus the registered sizes are of. */
  val CorpusFrom: LocalDate = LocalDate.parse("2025-03-10")
  val CorpusTo: LocalDate   = LocalDate.parse("2025-03-12")

  /** Repos per day among the first 20,000 and 100,000 rows of that corpus (corpus seed 20261211). */
  val Days20k: Map[String, Int]  = Map("2025-03-10" -> 6654, "2025-03-11" -> 6751, "2025-03-12" -> 6595)
  val Days100k: Map[String, Int] = Map("2025-03-10" -> 33271, "2025-03-11" -> 33754, "2025-03-12" -> 32975)

  /** The LSH experiments, run on their own (not in [[Experiments.All]]; see [[LshExperiment]]). */
  lazy val Registered: Seq[LshExperiment] = Seq(LshExperiment20k, LshExperiment100k)

  /** `EvalRunner`'s options (`--date`, `--repeats`, structure names), for [[Registered]] only:
    * {{{
    *   sbt --java-home <JDK 21> 'set batch / run / javaOptions += "-Xmx8g"' \
    *     "batch/runMain starstorm.batch.eval.LshExperiment --date=2025-03-12 --repeats=3"
    * }}}
    */
  def main(args: Array[String]): Unit = EvalRunner.runJob(args, Registered)

  /** A day as the number `yyyyMMdd` (params hold numbers only). */
  def dateNumber(day: LocalDate): Double = (day.getYear * 10000 + day.getMonthValue * 100 + day.getDayOfMonth).toDouble

  /** (bits per band, bands): all from the 128 production hyperplanes, in order. */
  val Layouts: Seq[(Int, Int)] = Seq((4, 32), (8, 16), (12, 10))

  /** Evaluation-only alternatives to production's 16 × 8 ([[LshCandidateExperiment]]), from the same planes:
    * 21 bands × 6 bits = the first 126 of the 128 (planes 126 and 127 unused).
    */
  val CandidateLayouts: Seq[(Int, Int)] = Seq((6, 21))

  /** Production layout and plane count (contracts.md `lsh_config`). */
  val ProductionBands       = 16
  val ProductionRowsPerBand = 8

  /** Main queries, drawn from the first [[QueryPool]] corpus rows with [[QuerySeed]]. */
  val MainQueries = 1000
  val QueryPool   = 20000
  val QuerySeed   = 20261212

  val K = 10

  /** The 20 written queries (`lsh/search-queries.txt`): one per line, blank lines and `#` comments ignored. */
  def writtenQueries(): Seq[String] = {
    val in = Option(getClass.getResourceAsStream("/lsh/search-queries.txt"))
      .getOrElse(throw new IllegalStateException("lsh/search-queries.txt is not on the classpath"))
    val source = Source.fromInputStream(in, StandardCharsets.UTF_8.name())
    try source.getLines().map(_.trim).filter(l => l.nonEmpty && !l.startsWith("#")).toVector
    finally source.close()
  }

  /** The main query rows: the first [[MainQueries]] of rows `0 until pool`, ordered by
    * `(MurmurHash3.stringHash(repo, QuerySeed), repo)`.
    */
  def sampleSources(repos: Array[String], pool: Int = QueryPool, count: Int = MainQueries): Array[Int] = {
    require(repos.length >= pool, s"need $pool repos to draw the queries from, have ${repos.length}")
    require(count <= pool, s"cannot draw $count queries from $pool repos")
    (0 until pool).sortBy(i => (MurmurHash3.stringHash(repos(i), QuerySeed), repos(i))).take(count).toArray
  }

  /** The middle value (the upper one of two), as [[EvalRunner.timed]] picks its median. */
  def medianOf(values: Seq[Double]): Double = {
    require(values.nonEmpty, "no values")
    val sorted = values.sorted
    sorted(sorted.size / 2)
  }

  /** The production hyperplanes laid out as `bands` × `bits`: the first `bands × bits` planes, in order. */
  def layout(production: LshConfigDoc, bits: Int, bands: Int): LshIndex = {
    require(bits * bands <= production.hyperplanes.size, s"$bands x $bits needs ${bits * bands} planes, there are ${production.hyperplanes.size}")
    LshIndex.fromDoc(production.copy(bands = bands, rowsPerBand = bits, hyperplanes = production.hyperplanes.take(bits * bands)))
  }

}

/** One side's answer: the top-10 repo names of every main and written query, and for the approximate side
  * the candidates per main query, this run's latency pairs so far (p50, p95 per repeat) and facts to keep.
  */
final class LshAnswer(
    val main: Array[Array[String]],
    val written: Array[Array[String]],
    val candidates: Array[Int],
    val latency: Vector[(Double, Double)],
    val info: Map[String, Double]
)

/** The vectors of a dataset, with what ranking needs: each row's norm and repo name. */
final class VectorTable(val repoNames: Array[String], val vectors: Array[Array[Double]], val norms: Array[Double]) {
  require(repoNames.length == vectors.length && vectors.length == norms.length, "names, vectors and norms differ in size")

  def size: Int = vectors.length

  def names(rows: Array[Int]): Array[String] = rows.map(repoNames)

  /** The best `k` of `rows` for `query`: exact cosine, highest first, equal scores by repo name; `exclude` is
    * left out (-1: nothing). The contract's ranking, on arrays.
    */
  def topK(query: Array[Double], queryNorm: Double, rows: Array[Int], exclude: Int, k: Int = LshExperiment.K): Array[Int] = {
    val best   = new Array[Int](k)
    val scores = new Array[Double](k)
    var size   = 0
    var i      = 0
    while (i < rows.length) {
      val r = rows(i)
      if (r != exclude) {
        val score = TopK.cosine(query, queryNorm, vectors(r), norms(r))
        if (size < k || TopK.before(score, repoNames(r), scores(size - 1), repoNames(best(size - 1)))) {
          var pos = if (size < k) size else k - 1
          while (pos > 0 && TopK.before(score, repoNames(r), scores(pos - 1), repoNames(best(pos - 1)))) {
            best(pos) = best(pos - 1)
            scores(pos) = scores(pos - 1)
            pos -= 1
          }
          best(pos) = r
          scores(pos) = score
          if (size < k) size += 1
        }
      }
      i += 1
    }
    java.util.Arrays.copyOf(best, size)
  }
}

object TopK {

  /** `a` ranks before `b`: a higher score, or the same score and a smaller repo name. */
  def before(scoreA: Double, nameA: String, scoreB: Double, nameB: String): Boolean =
    scoreA > scoreB || (scoreA == scoreB && nameA.compareTo(nameB) < 0)

  def cosine(a: Array[Double], normA: Double, b: Array[Double], normB: Double): Double = {
    var dot = 0.0
    var i   = 0
    while (i < a.length) { dot += a(i) * b(i); i += 1 }
    dot / (normA * normB)
  }

  /** Euclidean length; the files only hold checked, non-zero embeddings. */
  def norm(v: Array[Double]): Double = math.sqrt(v.map(x => x * x).sum)
}

/** One setting's prepared structure: the layout and its bucket index (band key → rows). */
final class PreparedLayout(val index: LshIndex, val buckets: java.util.HashMap[String, Array[Int]], val buildMs: Long, val indexBytes: Long)

object PreparedLayout {
  def build(index: LshIndex, table: VectorTable): PreparedLayout = {
    val started = System.nanoTime()
    val lists   = new java.util.HashMap[String, mutable.ArrayBuilder.ofInt]()
    var r       = 0
    while (r < table.size) {
      index.bandKeys(table.vectors(r)).foreach { key =>
        var b = lists.get(key)
        if (b == null) { b = new mutable.ArrayBuilder.ofInt; lists.put(key, b) }
        b += r
      }
      r += 1
    }
    val buckets = new java.util.HashMap[String, Array[Int]](lists.size * 2)
    lists.forEach((key, b) => { buckets.put(key, b.result()); () })
    val buildMs = math.round((System.nanoTime() - started) / 1e6)
    new PreparedLayout(index, buckets, buildMs, Memory.estimate(buckets))
  }
}

/** The union of the buckets a query's band keys point to, each row once. Reuses one marker array. */
final class CandidateLookup(size: Int) {
  private val seen  = new Array[Int](size)
  private var stamp = 0

  def candidates(prepared: PreparedLayout, query: Array[Double], exclude: Int): Array[Int] = {
    stamp += 1
    val out = new mutable.ArrayBuilder.ofInt
    prepared.index.bandKeys(query).foreach { key =>
      val rows = prepared.buckets.get(key)
      if (rows != null) {
        var i = 0
        while (i < rows.length) {
          val r = rows(i)
          if (r != exclude && seen(r) != stamp) { seen(r) = stamp; out += r }
          i += 1
        }
      }
    }
    out.result()
  }
}

/** Everything read from `data/eval/lsh/`, checked to belong together. */
final class LshData(
    val header: CorpusHeader,
    val rows: Vector[CorpusRow],
    val repos: Array[String],
    val vectors: Array[Array[Double]],
    val norms: Array[Double],
    val queryTexts: Array[String],
    val queries: Array[Array[Double]],
    val queryNorms: Array[Double]
)

object LshData {

  /** Reads and checks the corpus, the repo embeddings and the query embeddings:
    *  - the embeddings were made from this exact corpus file (SHA-256) and are its first rows, in order;
    *  - the query embeddings are of exactly the written queries `expectedQueries`;
    *  - every vector has the same size and finite numbers, and none is all zeros.
    */
  def load(dir: Path, expectedQueries: Seq[String]): LshData = {
    val corpusPath    = dir.resolve("corpus.jsonl")
    val (header, rows) = LshCorpus.read(corpusPath)
    val sha           = LshCorpus.sha256(corpusPath)
    val repos         = LshEmbeddingFile.read(dir.resolve("embeddings.bin"))
    val queries       = LshEmbeddingFile.read(dir.resolve("queries.bin"))
    require(repos.kind == LshEmbeddingFile.Repos && queries.kind == LshEmbeddingFile.Queries, "embedding files of the wrong kind")
    require(repos.corpusSha == sha && queries.corpusSha == sha, s"embeddings were made from another corpus (corpus SHA-256 $sha); embed it again")
    require(repos.texts.length <= rows.size, "more embeddings than corpus rows")
    require(
      repos.texts.indices.forall(i => repos.texts(i) == rows(i).repo),
      "embeddings.bin is not the corpus's first rows in order"
    )
    require(queries.texts.toSeq == expectedQueries, "queries.bin is not of the current written queries (lsh/search-queries.txt); embed them again")
    val all = repos.vectors ++ queries.vectors
    require(all.forall(_.length == all.head.length), "vectors of different sizes")
    require(all.forall(_.forall(x => !x.isNaN && !x.isInfinite)), "a vector with NaN or infinite numbers")
    val norms      = repos.vectors.map(TopK.norm)
    val queryNorms = queries.vectors.map(TopK.norm)
    require((norms ++ queryNorms).forall(_ > 0.0), "an all-zero vector")
    new LshData(header, rows, repos.texts, repos.vectors, norms, queries.texts, queries.vectors, queryNorms)
  }

  /** The corpus file was built for these dates and this corpus seed (its header), as the params say. */
  def checkCorpus(header: CorpusHeader, from: LocalDate, to: LocalDate, corpusSeed: Int): Unit =
    require(
      header.from == from.toString && header.to == to.toString && header.seed == corpusSeed,
      s"corpus.jsonl is of ${header.from} to ${header.to} with corpus seed ${header.seed}; " +
        s"this experiment's params say $from to $to with corpus seed $corpusSeed"
    )

  /** The first `n` rows hold exactly the day counts the params say. */
  def checkDays(actual: Map[String, Int], expected: Map[String, Int], n: Int): Unit = {
    def show(m: Map[String, Int]) = m.toSeq.sorted.map { case (d, c) => s"$d $c" }.mkString(", ")
    require(actual == expected, s"the first $n corpus rows hold ${show(actual)}; the params say ${show(expected)}")
  }
}

/** One dataset size, prepared once: its table, the main query rows, its per-day sizes, every layout's index
  * and the latency buffers.
  */
final class SizeState(
    val data: LshData,
    val table: VectorTable,
    val sources: Array[Int],
    val days: Map[String, Int],
    val prepared: Map[(Int, Int), PreparedLayout],
    val latency: Map[(Int, Int), mutable.ArrayBuffer[(Double, Double)]]
) {
  lazy val tableBytes: Long = Memory.estimate(table)
}

object SizeState {

  /** @param lshSeed the production `embed.lshSeed`: the only seed the hyperplanes come from
    * @param layouts (bits per band, bands) to prepare, each from the first `bits × bands` production planes
    */
  def build(
      data: LshData,
      n: Int,
      lshSeed: Long,
      pool: Int,
      queryCount: Int,
      layouts: Seq[(Int, Int)] = LshExperiment.Layouts
  ): SizeState = {
    if (data.repos.length < n)
      throw new IllegalStateException(
        s"need $n embedded repos, embeddings.bin has ${data.repos.length} (corpus: ${data.header.count} eligible repos); " +
          "embed more with EmbedCorpus --limit, never run on a smaller set"
      )
    val table   = new VectorTable(data.repos.take(n), data.vectors.take(n), data.norms.take(n))
    val sources = LshExperiment.sampleSources(table.repoNames, pool, queryCount)
    require(sources.distinct.length == sources.length && sources.forall(_ < n), "main queries must be distinct rows of the dataset")
    val production = LshIndex.create(lshSeed, data.vectors.head.length, LshExperiment.ProductionBands, LshExperiment.ProductionRowsPerBand).toDoc(Instant.EPOCH)
    val prepared = layouts.map { case (bits, bands) =>
      (bits, bands) -> PreparedLayout.build(LshExperiment.layout(production, bits, bands), table)
    }.toMap
    new SizeState(
      data,
      table,
      sources,
      LshCorpus.daysIn(data.rows, n),
      prepared,
      layouts.map(l => l -> mutable.ArrayBuffer.empty[(Double, Double)]).toMap
    )
  }
}

/** `embeddings.bin` and `queries.bin`, written by the enricher's `EmbedCorpus` (which has its own copy of this
  * format: keep the two in step). Big-endian, `java.io.DataOutputStream`:
  * {{{
  *   UTF  "starstorm-lsh-embeddings"     Int  version (1)
  *   UTF  kind: "repos" or "queries"     Int  count      Int  dim
  *   UTF  corpus SHA-256                 UTF  model
  *   count × (UTF text, dim × Double)    text = repo name or query
  * }}}
  */
object LshEmbeddingFile {

  val Magic   = "starstorm-lsh-embeddings"
  val Version = 1
  val Repos   = "repos"
  val Queries = "queries"

  final class Contents(val kind: String, val corpusSha: String, val model: String, val texts: Array[String], val vectors: Array[Array[Double]])

  def read(path: Path): Contents = {
    require(Files.isRegularFile(path), s"no ${path.getFileName} in ${path.toAbsolutePath.getParent}; make it with EmbedCorpus embed")
    val in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path), 1 << 16))
    try {
      require(in.readUTF() == Magic, s"$path is not an LSH embedding file")
      val version = in.readInt()
      require(version == Version, s"$path has version $version, expected $Version")
      val kind  = in.readUTF()
      val count = in.readInt()
      val dim   = in.readInt()
      require(count >= 0 && dim > 0, s"$path: bad count $count or dim $dim")
      val sha     = in.readUTF()
      val model   = in.readUTF()
      val texts   = new Array[String](count)
      val vectors = new Array[Array[Double]](count)
      var i       = 0
      while (i < count) {
        texts(i) = in.readUTF()
        val v = new Array[Double](dim)
        var j = 0
        while (j < dim) { v(j) = in.readDouble(); j += 1 }
        vectors(i) = v
        i += 1
      }
      require(in.read() == -1, s"$path has data after its $count rows")
      new Contents(kind, sha, model, texts, vectors)
    } finally in.close()
  }

  /** Writes the format (tests; the real files come from `EmbedCorpus`). Never replaces an existing file. */
  def write(path: Path, kind: String, corpusSha: String, model: String, texts: Seq[String], vectors: Seq[Array[Double]]): Unit = {
    require(!Files.exists(path), s"$path already exists")
    require(texts.size == vectors.size && vectors.nonEmpty, "one vector per text, at least one")
    val part = path.resolveSibling(path.getFileName.toString + ".part")
    val out  = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(part), 1 << 16))
    try {
      out.writeUTF(Magic); out.writeInt(Version); out.writeUTF(kind)
      out.writeInt(texts.size); out.writeInt(vectors.head.length)
      out.writeUTF(corpusSha); out.writeUTF(model)
      texts.zip(vectors).foreach { case (t, v) =>
        require(v.length == vectors.head.length, "vectors of different sizes")
        out.writeUTF(t); v.foreach(out.writeDouble)
      }
    } finally out.close()
    Files.move(part, path, StandardCopyOption.ATOMIC_MOVE)
  }
}
