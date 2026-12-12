package starstorm.enricher.similar

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.security.MessageDigest
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable

import io.circe.parser.parse
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.lsh.LshIndex
import starstorm.common.model.TextSource
import starstorm.enricher.embed.{Embedder, MiniLmEmbedder}

/** Offline tools for the LSH search evaluation (F12, STA-13; ERD §7, §8), on files under `data/eval/lsh/`
  * (gitignored). Never touches MongoDB.
  *
  * {{{
  *   sbt --java-home <JDK 21> "enricher/runMain starstorm.enricher.similar.EmbedCorpus embed --limit=100000"
  *   sbt --java-home <JDK 21> "enricher/runMain starstorm.enricher.similar.EmbedCorpus judge --n=100000"
  *   sbt --java-home <JDK 21> "enricher/runMain starstorm.enricher.similar.EmbedCorpus precision"
  * }}}
  *
  *  - `embed`: embeds the first `--limit` repos of `corpus.jsonl` (from the batch `LshCorpus`) and the 20
  *    written queries, exactly as the enricher embeds a description (`RepoEnricher`: the description as Q1
  *    sends it, `MiniLmEmbedder`, `Embedder.checked`), into `embeddings.bin` and `queries.bin`, which the batch
  *    `LshExperiment` reads. Done once: an output with the same corpus, count and model is kept; a different
  *    one is refused unless `--force`.
  *  - `judge`: the top 5 of each written query with the real [[SimilarRepos]] at the production setting
  *    (16 bands × 8 bits from `embed.lshSeed`) over the first `--n` repos, written to
  *    `documents/search-judgments.tsv` with an empty `relevant` column to fill in by hand (1 or 0).
  *  - `precision`: precision@5 per query (relevant results ÷ 5; a missing rank counts as not relevant) and their
  *    mean, from the filled-in judgments, written between the markers of `documents/search-evaluation.md`.
  *    Refuses while any `relevant` is empty.
  */
object EmbedCorpus {

  private val log = LoggerFactory.getLogger(getClass)

  val DefaultDir: Path        = Paths.get("data/eval/lsh")
  val DefaultQueries: Path    = Paths.get("modules/batch/src/main/resources/lsh/search-queries.txt")
  val DefaultJudgments: Path  = Paths.get("documents/search-judgments.tsv")
  val DefaultReport: Path     = Paths.get("documents/search-evaluation.md")
  val PrecisionStart          = "<!-- precision:start -->"
  val PrecisionEnd            = "<!-- precision:end -->"
  val JudgedK                 = 5
  val JudgmentColumns: Seq[String] = Seq("query_id", "query", "rank", "repo", "score", "label", "description", "relevant")

  def main(args: Array[String]): Unit = {
    val (command, options) = args.toList match {
      case c :: rest => (c, parseOptions(rest))
      case Nil       => usage("no command given")
    }
    command match {
      case "embed" =>
        val config   = StarStormConfig.load()
        val modelDir = Paths.get(config.embed.modelDir)
        val embedder = MiniLmEmbedder.load(modelDir)
        try
          embed(
            corpus = options.path("corpus", DefaultDir.resolve("corpus.jsonl")),
            limit = options.int("limit", 100000),
            queries = options.path("queries", DefaultQueries),
            outDir = options.path("out-dir", DefaultDir),
            embedder = embedder,
            model = modelName(modelDir),
            force = options.flag("force")
          )
        finally embedder.close()
      case "judge" =>
        val config = StarStormConfig.load()
        judge(
          dir = options.path("dir", DefaultDir),
          n = options.int("n", 100000),
          index = LshIndex.create(config.embed.lshSeed), // the production 16 x 8 setting, as lsh_config holds it
          out = options.path("out", DefaultJudgments),
          force = options.flag("force")
        )
      case "precision" =>
        val text = precision(options.path("judgments", DefaultJudgments), options.path("report", DefaultReport))
        println(text)
      case other => usage(s"unknown command '$other'")
    }
  }

  private def usage(problem: String): Nothing = {
    System.err.println(s"$problem\nUsage: EmbedCorpus embed [--limit=N] [--force] | judge [--n=N] [--force] | precision")
    sys.exit(2)
  }

  // ------------------------------------------------------------------------------------------------ embed

  /** One corpus repo as `embed` needs it. */
  final case class Row(order: Int, repo: String, description: String)

  /** Embeds the first `limit` corpus repos and the written queries into `outDir`. Returns whether it wrote. */
  def embed(corpus: Path, limit: Int, queries: Path, outDir: Path, embedder: Embedder, model: String, force: Boolean): Boolean = {
    require(limit > 0, s"--limit must be positive, was $limit")
    val sha  = sha256(corpus)
    val rows = readCorpus(corpus)
    if (rows.size < limit)
      throw new IllegalStateException(s"the corpus has ${rows.size} repos, fewer than --limit=$limit; never embedding a smaller set silently")
    val texts    = readQueries(queries)
    val reposOut = outDir.resolve("embeddings.bin")
    val queryOut = outDir.resolve("queries.bin")
    val wanted   = Seq(reposOut -> (EmbeddingFile.Repos, limit), queryOut -> (EmbeddingFile.Queries, texts.size))
    val existing = wanted.filter { case (p, _) => Files.exists(p) }
    if (existing.nonEmpty && !force) {
      val same = existing.forall { case (p, (kind, count)) =>
        val h = EmbeddingFile.header(p)
        h.kind == kind && h.count == count && h.corpusSha == sha && h.model == model
      }
      if (same && existing.size == wanted.size) {
        log.info(s"$reposOut and $queryOut already hold these embeddings (same corpus, count and model); nothing to do")
        return false
      }
      throw new IllegalStateException(
        s"${existing.map(_._1).mkString(" and ")} already exist${if (same) " but are incomplete" else " and were made from another corpus, count or model"}; pass --force to replace them"
      )
    }
    Files.createDirectories(outDir)
    val started = System.nanoTime()
    val vectors = rows.take(limit).map { r =>
      if (r.order > 0 && r.order % 10000 == 0)
        log.info(f"embedded ${r.order}%,d of $limit%,d (${r.order / ((System.nanoTime() - started) / 1e9)}%.0f per s)")
      Embedder.checked(embedder.embed(r.description)).toArray
    }
    val queryVectors = texts.map(t => Embedder.checked(embedder.embed(t)).toArray)
    EmbeddingFile.write(reposOut, EmbeddingFile.Repos, sha, model, rows.take(limit).map(_.repo), vectors, force)
    EmbeddingFile.write(queryOut, EmbeddingFile.Queries, sha, model, texts, queryVectors, force)
    log.info(f"wrote $limit%,d repo and ${texts.size} query embeddings to $outDir in ${(System.nanoTime() - started) / 1e9}%.0f s")
    true
  }

  /** The written queries: one per line, blank lines and `#` comments skipped (as `LshExperiment` reads them). */
  def readQueries(path: Path): Vector[String] = {
    val lines = Files.readAllLines(path, StandardCharsets.UTF_8).asScala.map(_.trim).filter(l => l.nonEmpty && !l.startsWith("#")).toVector
    require(lines.nonEmpty, s"no queries in $path")
    lines
  }

  /** The corpus rows (header checked; rows numbered 0, 1, 2…). */
  def readCorpus(path: Path): Vector[Row] = {
    require(Files.isRegularFile(path), s"no corpus at ${path.toAbsolutePath}; build it with the batch LshCorpus first")
    val lines = Files.lines(path, StandardCharsets.UTF_8)
    try {
      val it     = lines.iterator().asScala
      val header = parse(if (it.hasNext) it.next() else "").fold(e => throw new IllegalArgumentException(s"$path: bad header: ${e.message}"), _.hcursor)
      require(header.get[String]("kind").toOption.contains("starstorm-lsh-corpus"), s"$path is not an LSH corpus")
      require(header.get[Int]("version").toOption.contains(1), s"$path: unsupported corpus version")
      val count = header.get[Int]("count").fold(_ => throw new IllegalArgumentException(s"$path: no count"), identity)
      val rows = it.zipWithIndex.map { case (line, i) =>
        val c = parse(line).fold(e => throw new IllegalArgumentException(s"$path row $i: ${e.message}"), _.hcursor)
        val row = (for {
          order <- c.get[Int]("order")
          repo  <- c.get[String]("repo")
          desc  <- c.get[String]("description")
        } yield Row(order, repo, desc)).fold(_ => throw new IllegalArgumentException(s"$path row $i: missing fields"), identity)
        require(row.order == i, s"$path row $i has order ${row.order}")
        row
      }.toVector
      require(rows.size == count, s"$path: header says $count rows, found ${rows.size}")
      rows
    } finally lines.close()
  }

  /** What identifies the model: its file's SHA-256 and the token limit. */
  def modelName(modelDir: Path): String =
    s"all-MiniLM-L6-v2 ${MiniLmEmbedder.ModelFile} sha256=${sha256(modelDir.resolve(MiniLmEmbedder.ModelFile))} maxTokens=${MiniLmEmbedder.DefaultMaxTokens}"

  def sha256(path: Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val in: InputStream = Files.newInputStream(path)
    try {
      val buf = new Array[Byte](1 << 16)
      Iterator.continually(in.read(buf)).takeWhile(_ != -1).foreach(k => digest.update(buf, 0, k))
    } finally in.close()
    digest.digest().map(b => f"$b%02x").mkString
  }

  // ------------------------------------------------------------------------------------------------ judge

  /** Writes the top [[JudgedK]] of each written query to `out`, with an empty `relevant` column. */
  def judge(dir: Path, n: Int, index: LshIndex, out: Path, force: Boolean): Unit = {
    if (Files.exists(out) && !force)
      throw new IllegalStateException(s"$out already exists (it may hold your judgments); pass --force to replace it")
    val corpusPath = dir.resolve("corpus.jsonl")
    val sha        = sha256(corpusPath)
    val repos      = EmbeddingFile.read(dir.resolve("embeddings.bin"))
    val queries    = EmbeddingFile.read(dir.resolve("queries.bin"))
    require(repos.corpusSha == sha && queries.corpusSha == sha, "the embeddings were made from another corpus; run embed again")
    if (repos.texts.length < n) throw new IllegalStateException(s"need $n embedded repos, have ${repos.texts.length}")
    val descriptions = readCorpus(corpusPath).take(n).map(_.description)
    val source       = new CorpusCandidates(index, repos.texts.take(n), repos.vectors.take(n))
    val similar      = new SimilarRepos(index, source, k = JudgedK)
    val lines = mutable.ArrayBuffer(JudgmentColumns.mkString("\t"))
    queries.texts.indices.foreach { q =>
      similar.searchEmbedding(queries.vectors(q).toSeq).zipWithIndex.foreach { case (r, rank) =>
        val row = source.rowOf(r.repo)
        lines += Seq(
          (q + 1).toString,
          clean(queries.texts(q)),
          (rank + 1).toString,
          r.repo,
          "%.4f".formatLocal(Locale.ROOT, r.score),
          r.label,
          clean(descriptions(row)).take(300),
          ""
        ).mkString("\t")
      }
    }
    Option(out.toAbsolutePath.getParent).foreach(p => Files.createDirectories(p))
    Files.write(out, (lines.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
    log.info(s"wrote ${lines.size - 1} results of ${queries.texts.length} queries to $out; fill in 'relevant' (1 or 0), then run precision")
  }

  private def clean(s: String): String = s.replaceAll("[\\t\\r\\n]+", " ").trim

  /** The first `n` embedded repos as a [[CandidateSource]], with buckets for `index`'s band keys. All come
    * from descriptions (`textSource` = description).
    */
  final class CorpusCandidates(index: LshIndex, repos: Array[String], vectors: Array[Array[Double]]) extends CandidateSource {
    private val rows: Map[String, Int] = repos.zipWithIndex.toMap
    private val buckets: Map[String, Array[Int]] = {
      val b = mutable.HashMap.empty[String, mutable.ArrayBuilder.ofInt]
      vectors.indices.foreach(r => index.bandKeys(vectors(r).toSeq).foreach(k => b.getOrElseUpdate(k, new mutable.ArrayBuilder.ofInt) += r))
      b.map { case (k, v) => k -> v.result() }.toMap
    }

    def rowOf(repo: String): Int = rows(repo)

    override def candidates(bandKeys: Seq[String], exclude: Option[String]): Seq[Candidate] =
      bandKeys.distinct
        .flatMap(k => buckets.getOrElse(k, Array.emptyIntArray))
        .distinct
        .filterNot(r => exclude.contains(repos(r)))
        .map(r => Candidate(repos(r), vectors(r).toSeq, TextSource.Description))

    override def source(repo: String): SourceRepo =
      rows.get(repo).fold[SourceRepo](SourceRepo.Unknown)(r => SourceRepo.Searchable(Candidate(repo, vectors(r).toSeq, TextSource.Description)))
  }

  // -------------------------------------------------------------------------------------------- precision

  /** Precision@5 of one written query. */
  final case class QueryPrecision(id: Int, query: String, relevant: Int) {
    def precision: Double = relevant.toDouble / JudgedK
  }

  /** Reads the filled-in judgments; fails while a `relevant` value is not 1 or 0. */
  def readJudgments(path: Path): Seq[QueryPrecision] = {
    val lines = Files.readAllLines(path, StandardCharsets.UTF_8).asScala.filter(_.nonEmpty).toVector
    require(lines.headOption.contains(JudgmentColumns.mkString("\t")), s"$path does not start with the judgment header")
    val rows = lines.tail.zipWithIndex.map { case (l, i) =>
      val f = l.split("\t", -1)
      require(f.length == JudgmentColumns.size, s"$path line ${i + 2}: ${f.length} columns, expected ${JudgmentColumns.size}")
      (f(0).toInt, f(1), f(2).toInt, f(7).trim, i + 2)
    }
    val unjudged = rows.filterNot(r => r._4 == "0" || r._4 == "1")
    require(
      unjudged.isEmpty,
      s"${unjudged.size} results are not judged yet (relevant must be 1 or 0), e.g. line ${unjudged.headOption.map(_._5).getOrElse(0)}"
    )
    rows.groupBy(r => (r._1, r._2)).toSeq.sortBy(_._1._1).map { case ((id, query), rs) =>
      require(rs.map(_._3).distinct.size == rs.size && rs.forall(r => r._3 >= 1 && r._3 <= JudgedK), s"query $id: ranks must be distinct, 1 to $JudgedK")
      QueryPrecision(id, query, rs.count(_._4 == "1"))
    }
  }

  /** The precision table: one row per query, then the mean. */
  def precisionTable(results: Seq[QueryPrecision]): String = {
    require(results.nonEmpty, "no judged queries")
    val mean = results.map(_.precision).sum / results.size
    val rows = results.map(r => "| %d | %s | %d of %d | %.2f |".formatLocal(Locale.ROOT, r.id, r.query.replace("|", "\\|"), r.relevant, JudgedK, r.precision))
    (Seq("| # | Query | Relevant in top 5 | Precision@5 |", "|---|---|---|---|") ++ rows ++
      Seq("| | **Mean** | | **%.2f** |".formatLocal(Locale.ROOT, mean))).mkString("\n")
  }

  /** Computes precision@5 from `judgments` and writes the table between the markers of `report`. */
  def precision(judgments: Path, report: Path): String = {
    val table = precisionTable(readJudgments(judgments))
    val text  = new String(Files.readAllBytes(report), StandardCharsets.UTF_8)
    val start = text.indexOf(PrecisionStart)
    val end   = text.indexOf(PrecisionEnd)
    require(start >= 0 && end > start, s"$report has no $PrecisionStart … $PrecisionEnd section")
    val updated = text.substring(0, start + PrecisionStart.length) + "\n" + table + "\n" + text.substring(end)
    Files.write(report, updated.getBytes(StandardCharsets.UTF_8))
    table
  }

  // ---------------------------------------------------------------------------------------------- options

  final case class Options(values: Map[String, String], flags: Set[String]) {
    def path(name: String, default: Path): Path = values.get(name).map(p => Paths.get(p)).getOrElse(default)
    def int(name: String, default: Int): Int    = values.get(name).map(_.toInt).getOrElse(default)
    def flag(name: String): Boolean             = flags.contains(name)
  }

  def parseOptions(args: Seq[String]): Options =
    args.foldLeft(Options(Map.empty, Set.empty)) {
      case (o, a) if a.startsWith("--") && a.contains("=") =>
        val (k, v) = a.drop(2).span(_ != '=')
        o.copy(values = o.values + (k -> v.drop(1)))
      case (o, a) if a.startsWith("--") => o.copy(flags = o.flags + a.drop(2))
      case (_, a)                       => throw new IllegalArgumentException(s"unexpected argument '$a'")
    }
}

/** `embeddings.bin` / `queries.bin`, read by the batch `LshExperiment` (`LshEmbeddingFile`, its own copy of
  * this format: keep the two in step). Big-endian, `java.io.DataOutputStream`:
  * {{{
  *   UTF  "starstorm-lsh-embeddings"     Int  version (1)
  *   UTF  kind: "repos" or "queries"     Int  count      Int  dim
  *   UTF  corpus SHA-256                 UTF  model
  *   count × (UTF text, dim × Double)    text = repo name or query
  * }}}
  */
object EmbeddingFile {

  val Magic   = "starstorm-lsh-embeddings"
  val Version = 1
  val Repos   = "repos"
  val Queries = "queries"

  final case class Header(kind: String, count: Int, dim: Int, corpusSha: String, model: String)

  final class Contents(val header: Header, val texts: Array[String], val vectors: Array[Array[Double]]) {
    def corpusSha: String = header.corpusSha
  }

  def header(path: Path): Header = {
    val in = open(path)
    try readHeader(in, path)
    finally in.close()
  }

  def read(path: Path): Contents = {
    val in = open(path)
    try {
      val h       = readHeader(in, path)
      val texts   = new Array[String](h.count)
      val vectors = new Array[Array[Double]](h.count)
      var i       = 0
      while (i < h.count) {
        texts(i) = in.readUTF()
        val v = new Array[Double](h.dim)
        var j = 0
        while (j < h.dim) { v(j) = in.readDouble(); j += 1 }
        vectors(i) = v
        i += 1
      }
      require(in.read() == -1, s"$path has data after its ${h.count} rows")
      new Contents(h, texts, vectors)
    } finally in.close()
  }

  /** Writes through a `.part` file renamed at the end. Replaces an existing file only with `force`. */
  def write(path: Path, kind: String, corpusSha: String, model: String, texts: Seq[String], vectors: Seq[Array[Double]], force: Boolean): Unit = {
    if (Files.exists(path) && !force) throw new IllegalStateException(s"$path already exists; pass --force to replace it")
    require(texts.size == vectors.size && vectors.nonEmpty, "one vector per text, at least one")
    val dim  = vectors.head.length
    val part = path.resolveSibling(path.getFileName.toString + ".part")
    val out  = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(part), 1 << 16))
    try {
      out.writeUTF(Magic); out.writeInt(Version); out.writeUTF(kind)
      out.writeInt(texts.size); out.writeInt(dim)
      out.writeUTF(corpusSha); out.writeUTF(model)
      texts.zip(vectors).foreach { case (t, v) =>
        require(v.length == dim, "vectors of different sizes")
        out.writeUTF(t); v.foreach(out.writeDouble)
      }
    } finally out.close()
    Files.move(part, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
  }

  private def open(path: Path): DataInputStream = {
    require(Files.isRegularFile(path), s"no ${path.toAbsolutePath}; make it with EmbedCorpus embed")
    new DataInputStream(new BufferedInputStream(Files.newInputStream(path), 1 << 16))
  }

  private def readHeader(in: DataInputStream, path: Path): Header = {
    require(in.readUTF() == Magic, s"$path is not an LSH embedding file")
    val version = in.readInt()
    require(version == Version, s"$path has version $version, expected $Version")
    val kind  = in.readUTF()
    val count = in.readInt()
    val dim   = in.readInt()
    require(count >= 0 && dim > 0, s"$path: bad count $count or dim $dim")
    Header(kind, count, dim, in.readUTF(), in.readUTF())
  }
}
