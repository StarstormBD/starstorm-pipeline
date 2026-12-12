package starstorm.batch.eval

import java.nio.file.{Files, Path}
import java.time.{Instant, LocalDate}

import scala.collection.mutable

import starstorm.batch.baselines.SparkSuite
import starstorm.common.lsh.LshIndex
import starstorm.common.model.{ErrorMetric, EvalRunDoc, GhEvent, Structure}
import starstorm.common.mongo.Ids

/** The LSH experiment (STA-13) on small generated data: layouts from the production planes, candidate nesting,
  * ranking, recall, latency medians, memory, and the checks that stop it on wrong or too little data.
  */
class LshExperimentSpec extends SparkSuite {

  private val days = Seq("2025-03-10", "2025-03-11", "2025-03-12")

  /** `count` unit vectors of `dim` numbers in `clusters` groups (centre + noise), reproducible from `seed`. */
  private def clustered(count: Int, dim: Int, clusters: Int, seed: Long, noise: Double = 0.35): Array[Array[Double]] = {
    val rng     = new java.util.Random(seed)
    val centres = Array.fill(clusters)(Array.fill(dim)(rng.nextGaussian()))
    Array.tabulate(count) { i =>
      val v = centres(i % clusters).map(_ + noise * rng.nextGaussian())
      val n = math.sqrt(v.map(x => x * x).sum)
      v.map(_ / n)
    }
  }

  private val queries = Seq("first written query", "second written query")

  /** A data directory as LshCorpus and EmbedCorpus would leave it: `count` corpus rows, the first `embedded`
    * of them embedded, and the written queries.
    */
  private def dataDir(count: Int, embedded: Int, dim: Int = 16, texts: Seq[String] = queries): Path = {
    val dir  = Files.createTempDirectory("lsh-eval")
    val rows = (0 until count).map(i => CorpusRow(i, f"o/r$i%05d", days(i % 3), Instant.parse(s"${days(i % 3)}T10:00:00Z"), s"repo $i")).toVector
    LshCorpus.write(dir.resolve("corpus.jsonl"), CorpusHeader(days.head, days.last, 7, count, LshCorpus.daysIn(rows, count)), rows, force = false)
    val sha     = LshCorpus.sha256(dir.resolve("corpus.jsonl"))
    val vectors = clustered(embedded, dim, clusters = 12, seed = 3)
    LshEmbeddingFile.write(dir.resolve("embeddings.bin"), LshEmbeddingFile.Repos, sha, "fake", rows.take(embedded).map(_.repo), vectors)
    LshEmbeddingFile.write(dir.resolve("queries.bin"), LshEmbeddingFile.Queries, sha, "fake", texts, clustered(texts.size, dim, 2, seed = 9))
    dir
  }

  private def context(): EvalContext = {
    import spark.implicits._
    new EvalContext(spark, TestConfig.config, LocalDate.parse("2025-03-12"), Seq.empty[GhEvent].toDS())
  }

  /** The day counts among the first `n` rows of a [[dataDir]] corpus (row i is of day i mod 3). */
  private def daysOf(n: Int): Map[String, Int] = (0 until n).groupBy(i => days(i % 3)).map { case (d, rows) => d -> rows.size }

  private def experiment(
      dir: Path,
      n: Int,
      expectedDays: Option[Map[String, Int]] = None,
      corpusSeed: Int = 7,
      layouts: Seq[(Int, Int)] = LshExperiment.Layouts
  ) =
    new LshExperiment(
      n,
      expectedDays.getOrElse(daysOf(n)),
      corpusSeed = corpusSeed,
      dir = dir,
      pool = 100,
      queryCount = 30,
      expectedQueries = () => queries,
      layouts = layouts
    )

  private val production = LshIndex.create(20261207L).toDoc(Instant.EPOCH)

  test("the hyperplanes come from embed.lshSeed (the production 20261207), never from the corpus or query seed") {
    assertEquals(TestConfig.config.embed.lshSeed, 20261207L)
    val dir = dataDir(count = 120, embedded = 120)
    val e   = experiment(dir, n = 100)
    val s   = e.state(context())
    val prodDoc = LshIndex.create(TestConfig.config.embed.lshSeed, 16, 16, 8).toDoc(Instant.EPOCH)
    LshExperiment.Layouts.foreach { case (bits, bands) =>
      val doc = s.prepared((bits, bands)).index.toDoc(Instant.EPOCH)
      assertEquals(doc.seed, 20261207L)
      assertEquals(doc.hyperplanes, prodDoc.hyperplanes.take(bits * bands))
    }
    val production = LshIndex.fromDoc(prodDoc) // as the enricher loads lsh_config
    assert(s.table.vectors.forall(v => s.prepared((8, 16)).index.bandKeys(v) == production.bandKeys(v)), "16 x 8 keys are the production keys")
    val approx = e.approx(context(), e.settings.head).answer
    assertEquals(approx.info("lsh_seed"), 20261207.0)
    assertEquals(approx.info("query_seed"), LshExperiment.QuerySeed.toDouble)
    assert(e.settings.forall(_("seed") == 7.0), "the seed param is the corpus seed")
  }

  test("the three layouts come from the production hyperplanes, in order: 32 x 4, 16 x 8 and 10 x 12 (120 planes)") {
    val v = clustered(1, 384, 1, seed = 1).head
    LshExperiment.Layouts.foreach { case (bits, bands) =>
      val index = LshExperiment.layout(production, bits, bands)
      val doc   = index.toDoc(Instant.EPOCH)
      assertEquals(doc.hyperplanes, production.hyperplanes.take(bits * bands))
      val keys = index.bandKeys(v)
      assertEquals(keys.size, bands)
      assert(keys.zipWithIndex.forall { case (k, b) => k == s"$b-${k.drop(s"$b-".length)}" && k.drop(s"$b-".length).length == bits }, keys.toString)
    }
    assertEquals(LshExperiment.Layouts.map { case (b, n) => b * n }, Seq(128, 128, 120))
    assertEquals(LshExperiment.layout(production, 8, 16).bandKeys(v), LshIndex.fromDoc(production).bandKeys(v)) // 16 x 8 is production
  }

  test("candidates are nested for these three layouts (12 bits within 8 within 4), so recall is ordered per query") {
    val vectors = clustered(1500, 384, clusters = 30, seed = 5, noise = 0.6)
    val table   = new VectorTable(Array.tabulate(vectors.length)(i => f"o/r$i%05d"), vectors, vectors.map(TopK.norm))
    val prepared = LshExperiment.Layouts.map { case (bits, bands) => bits -> PreparedLayout.build(LshExperiment.layout(production, bits, bands), table) }.toMap
    val lookup   = new CandidateLookup(table.size)
    val all      = Array.range(0, table.size)
    (0 until 200).foreach { q =>
      val c = prepared.map { case (bits, p) => bits -> lookup.candidates(p, vectors(q), exclude = q).toSet }
      assert(c(12).subsetOf(c(8)), s"query $q: 12-bit candidates not within 8-bit")
      assert(c(8).subsetOf(c(4)), s"query $q: 8-bit candidates not within 4-bit")
      val exact  = table.names(table.topK(vectors(q), table.norms(q), all, exclude = q))
      val recall = c.map { case (bits, cs) => bits -> Errors.recallAtK(table.names(table.topK(vectors(q), table.norms(q), cs.toArray, exclude = q)), exact) }
      assert(recall(12) <= recall(8) && recall(8) <= recall(4), s"query $q: $recall")
    }
  }

  test("each layout on its own: the approximate top 10 is the exact ranking of its candidates") {
    val vectors = clustered(600, 384, clusters = 10, seed = 6)
    val table   = new VectorTable(Array.tabulate(vectors.length)(i => f"o/r$i%05d"), vectors, vectors.map(TopK.norm))
    val lookup  = new CandidateLookup(table.size)
    LshExperiment.Layouts.foreach { case (bits, bands) =>
      val p = PreparedLayout.build(LshExperiment.layout(production, bits, bands), table)
      (0 until 50).foreach { q =>
        val cands = lookup.candidates(p, vectors(q), exclude = q)
        assertEquals(cands.distinct.length, cands.length, "each candidate once")
        assert(!cands.contains(q), "the query repo is not its own candidate")
        val keys = p.index.bandKeys(vectors(q)).toSet
        assert(cands.forall(r => p.index.bandKeys(vectors(r)).exists(keys)), "every candidate shares a band key")
        val bruteForce = cands.toSeq
          .map(r => (r, TopK.cosine(vectors(q), table.norms(q), vectors(r), table.norms(r))))
          .sortBy { case (r, s) => (-s, table.repoNames(r)) }
          .take(10)
          .map(_._1)
        assertEquals(table.topK(vectors(q), table.norms(q), cands, exclude = q).toSeq, bruteForce)
      }
    }
  }

  test("ranking: highest cosine first, equal scores by repo name, the source excluded, at most k") {
    val v     = Array(Array(1.0, 0.0), Array(1.0, 0.0), Array(1.0, 0.0), Array(0.0, 1.0), Array(2.0, 0.1))
    val table = new VectorTable(Array("o/me", "z/twin", "a/twin", "o/other", "o/long"), v, v.map(TopK.norm))
    val top   = table.names(table.topK(v(0), table.norms(0), Array(0, 1, 2, 3, 4), exclude = 0))
    assertEquals(top.toSeq, Seq("a/twin", "z/twin", "o/long", "o/other"))
    assertEquals(table.topK(v(0), table.norms(0), Array(1, 2, 3, 4), exclude = -1, k = 2).length, 2)
  }

  test("recall is 1 when every true neighbour shares a key, 0 when no repo shares one") {
    val q     = clustered(1, 384, 1, seed = 2).head
    val far   = q.map(-_) // opposite: every sign bit differs, so it never shares a key
    val vs    = Array(q) ++ Array.fill(12)(q.clone()) ++ Array.fill(5)(far.clone())
    val table = new VectorTable(Array.tabulate(vs.length)(i => f"o/r$i%02d"), vs, vs.map(TopK.norm))
    val p     = PreparedLayout.build(LshExperiment.layout(production, 8, 16), table)
    val look  = new CandidateLookup(table.size)
    val all   = Array.range(0, table.size)
    val exact = table.names(table.topK(q, 1.0, all, exclude = 0))
    assertEquals(Errors.recallAtK(table.names(table.topK(q, 1.0, look.candidates(p, q, exclude = 0), exclude = 0)), exact), 1.0)
    val fromFar = look.candidates(p, far, exclude = 13)
    assert(fromFar.forall(_ >= 13), "the opposite vector only finds its own copies")
    val onlyQ = new VectorTable(Array("o/q", "o/far"), Array(q, far), Array(1.0, 1.0))
    val p2    = PreparedLayout.build(LshExperiment.layout(production, 8, 16), onlyQ)
    assertEquals(new CandidateLookup(2).candidates(p2, q, exclude = 0).length, 0) // nothing shares a key: empty
  }

  test("a full run: three eval_runs documents with recall, latency medians over the repeats, memory and the params") {
    val dir     = dataDir(count = 260, embedded = 240)
    val e       = experiment(dir, n = 200)
    val written = mutable.ArrayBuffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(Seq(e), context(), repeats = 3, written += _)
    assertEquals(report.failures, Nil)
    assertEquals(written.size, 3)
    written.foreach { d =>
      assertEquals(d._id, Ids.evalRun(Structure.Lsh, "2025-03-12", d.params))
      assertEquals(d.metric, ErrorMetric.RecallAt10)
      assertEquals(d.params("n"), 200.0)
      assertEquals((d.params("corpus_from"), d.params("corpus_to"), d.params("queries"), d.params("seed")), (20250310.0, 20250312.0, 30.0, 7.0))
      assertEquals(days.map(day => d.params(s"days_$day")), Seq(67.0, 67.0, 66.0)) // the corpus's own counts, in params
      assertEquals(d.params("planes"), d.params("bitsPerBand") * d.params("bands"))
      assert(d.error >= 0.0 && d.error <= 1.0, d.error.toString)
      val x = d.extraMetrics
      assertEquals(x("latency_repeats"), 3.0)
      assertEquals(x("n"), 30.0)
      assertEquals(x("n_written"), 2.0)
      assert(x("query_ms_p50") >= 0.0 && x("query_ms_p95") >= x("query_ms_p50"), x.toString)
      assert(x("index_bytes") > 0 && d.approx.memoryBytes >= d.exact.memoryBytes + x("index_bytes").toLong, s"$x ${d.approx} ${d.exact}")
      assert(x("candidates_mean") <= 199.0 && x("candidate_share") <= 1.0)
      assert(!x.keys.exists(_.startsWith("days_")), x.keys.toString) // only in params
    }
    assertEquals(written.map(_.params("bitsPerBand")).toSet, Set(4.0, 8.0, 12.0))
    val byBits = written.map(d => d.params("bitsPerBand") -> d.error).toMap
    assert(byBits(12.0) <= byBits(8.0) && byBits(8.0) <= byBits(4.0), byBits.toString) // nested candidates, see above
  }

  test("query latency: p50 and p95 are taken per repeat, then the median of each over the repeats") {
    val e      = experiment(dataDir(count = 120, embedded = 120), n = 100)
    val main   = Array.fill(3)(Array("o/a"))
    val exact  = new LshAnswer(main, Array(Array("o/a")), Array.emptyIntArray, Vector.empty, Map.empty)
    val approx = new LshAnswer(main, Array(Array("o/a")), Array(5, 0, 7), Vector((1.0, 10.0), (3.0, 40.0), (2.0, 20.0)), Map.empty)
    val s      = e.score(approx, exact)
    assertEquals((s.extraMetrics("query_ms_p50"), s.extraMetrics("query_ms_p95")), (2.0, 20.0))
    assertEquals(s.extraMetrics("latency_repeats"), 3.0)
    assertEquals(s.extraMetrics("queries_empty"), 1.0)
    assertEquals(s.error, 1.0)
    assertEquals(LshExperiment.medianOf(Seq(5.0, 1.0, 3.0)), 3.0)
    assertEquals(LshExperiment.medianOf(Seq(4.0, 1.0)), 4.0) // like EvalRunner.timed: the upper middle
  }

  test("each run starts with empty latency buffers") {
    val e   = experiment(dataDir(count = 120, embedded = 120), n = 100)
    val ctx = context()
    e.prepare(ctx)
    e.approx(ctx, e.settings.head)
    e.approx(ctx, e.settings.head)
    assertEquals(e.state(ctx).latency((4, 32)).size, 2)
    e.prepare(ctx)
    assertEquals(e.state(ctx).latency((4, 32)).size, 0)
  }

  test("the main queries: reproducible, distinct, from the pool, so the same in both sizes") {
    val names = Array.tabulate(500)(i => f"o/r$i%05d")
    val a     = LshExperiment.sampleSources(names, pool = 100, count = 30)
    assertEquals(a.toSeq, LshExperiment.sampleSources(names.take(100) ++ Array.fill(50)("x/other"), pool = 100, count = 30).toSeq)
    assertEquals(a.distinct.length, 30)
    assert(a.forall(_ < 100))
    val dir   = dataDir(count = 300, embedded = 300)
    val ctx   = context()
    val small = experiment(dir, n = 150)
    val big   = experiment(dir, n = 300)
    assertEquals(small.state(ctx).sources.toSeq.map(small.state(ctx).table.repoNames), big.state(ctx).sources.toSeq.map(big.state(ctx).table.repoNames))
  }

  test("too few embedded repos: the run fails clearly, nothing is written for a smaller set") {
    val e       = experiment(dataDir(count = 300, embedded = 150), n = 200)
    val written = mutable.ArrayBuffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(Seq(e), context(), repeats = 1, written += _)
    assertEquals(written.size, 0)
    assert(report.failures.exists(_.contains("need 200 embedded repos, embeddings.bin has 150")), report.failures.toString)
    intercept[IllegalArgumentException](new LshExperiment(50, daysOf(50), dir = Files.createTempDirectory("x"), pool = 100))
  }

  test("day counts in params: they must sum to n and fall within the corpus dates") {
    val dir = Files.createTempDirectory("x")
    val e1  = intercept[IllegalArgumentException](experiment(dir, n = 100, expectedDays = Some(Map("2025-03-10" -> 99))))
    assert(e1.getMessage.contains("must sum to n = 100"), e1.getMessage)
    val e2 = intercept[IllegalArgumentException](experiment(dir, n = 100, expectedDays = Some(Map("2025-03-09" -> 50, "2025-03-10" -> 50))))
    assert(e2.getMessage.contains("outside 2025-03-10 to 2025-03-12"), e2.getMessage)
  }

  test("a corpus whose day counts differ from the params is refused; nothing is written") {
    val wrong   = Map("2025-03-10" -> 68, "2025-03-11" -> 66, "2025-03-12" -> 66) // sums to 200, but not this corpus
    val e       = experiment(dataDir(count = 260, embedded = 240), n = 200, expectedDays = Some(wrong))
    val written = mutable.ArrayBuffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(Seq(e), context(), repeats = 1, written += _)
    assertEquals(written.size, 0)
    assert(
      report.failures.exists(_.contains("the first 200 corpus rows hold 2025-03-10 67, 2025-03-11 67, 2025-03-12 66; the params say 2025-03-10 68")),
      report.failures.toString
    )
  }

  test("a corpus of other dates or another corpus seed than the params is refused; nothing is written") {
    val dir = dataDir(count = 120, embedded = 120)
    val written = mutable.ArrayBuffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(Seq(experiment(dir, n = 100, corpusSeed = 8)), context(), repeats = 1, written += _)
    assertEquals(written.size, 0)
    assert(report.failures.exists(_.contains("corpus seed 7; this experiment's params say 2025-03-10 to 2025-03-12 with corpus seed 8")), report.failures.toString)
    val header = LshCorpus.read(dir.resolve("corpus.jsonl"))._1
    LshData.checkCorpus(header, LocalDate.parse("2025-03-10"), LocalDate.parse("2025-03-12"), 7) // matches
    intercept[IllegalArgumentException](LshData.checkCorpus(header, LocalDate.parse("2025-03-11"), LocalDate.parse("2025-03-12"), 7))
    intercept[IllegalArgumentException](LshData.checkCorpus(header, LocalDate.parse("2025-03-10"), LocalDate.parse("2025-03-13"), 7))
  }

  test("files that don't belong together are refused") {
    val dir = dataDir(count = 120, embedded = 120)
    intercept[IllegalArgumentException](LshData.load(dir, Seq("another query", "second written query")))
    LshData.load(dir, queries) // the matching ones load
    val shuffled = Files.createTempDirectory("lsh-eval")
    val rows     = (0 until 10).map(i => CorpusRow(i, f"x/r$i%05d", days(i % 3), Instant.parse(s"${days(i % 3)}T10:00:00Z"), s"r $i")).toVector
    LshCorpus.write(shuffled.resolve("corpus.jsonl"), CorpusHeader(days.head, days.last, 7, 10, LshCorpus.daysIn(rows, 10)), rows, force = false)
    val sha = LshCorpus.sha256(shuffled.resolve("corpus.jsonl"))
    LshEmbeddingFile.write(shuffled.resolve("embeddings.bin"), LshEmbeddingFile.Repos, "not-" + sha, "fake", rows.map(_.repo), clustered(10, 4, 2, 1))
    LshEmbeddingFile.write(shuffled.resolve("queries.bin"), LshEmbeddingFile.Queries, sha, "fake", queries, clustered(2, 4, 1, 1))
    val e = intercept[IllegalArgumentException](LshData.load(shuffled, queries))
    assert(e.getMessage.contains("another corpus"), e.getMessage)
  }

  test("embedding files: written and read back exactly; an existing file is never replaced") {
    val dir = Files.createTempDirectory("lsh-eval")
    val v   = clustered(3, 5, 2, seed = 4)
    LshEmbeddingFile.write(dir.resolve("e.bin"), LshEmbeddingFile.Repos, "abc", "m", Seq("a/1", "b/2", "c/3"), v)
    val back = LshEmbeddingFile.read(dir.resolve("e.bin"))
    assertEquals((back.kind, back.corpusSha, back.model, back.texts.toSeq), (LshEmbeddingFile.Repos, "abc", "m", Seq("a/1", "b/2", "c/3")))
    assert(back.vectors.zip(v).forall { case (a, b) => a.sameElements(b) })
    intercept[IllegalArgumentException](LshEmbeddingFile.write(dir.resolve("e.bin"), LshEmbeddingFile.Repos, "x", "m", Seq("a/1"), v.take(1)))
  }

  test("the 20 approved written queries are on the classpath") {
    val qs = LshExperiment.writtenQueries()
    assertEquals(qs.size, 20)
    assertEquals(qs.distinct.size, 20)
    assertEquals(qs.head, "MCP server that lets an LLM query a PostgreSQL database")
  }

  test("21 x 6 (evaluation only): the first 126 production hyperplanes, 21 keys of 6 bits worked out by hand") {
    assertEquals(LshExperiment.CandidateLayouts, Seq((6, 21)))
    val index = LshExperiment.layout(production, 6, 21)
    val doc   = index.toDoc(Instant.EPOCH)
    assertEquals((doc.seed, doc.bands, doc.rowsPerBand, doc.dim), (20261207L, 21, 6, 384))
    assertEquals(doc.hyperplanes, production.hyperplanes.take(126)) // planes 126 and 127 unused
    clustered(50, 384, 5, seed = 11).foreach { v =>
      val byHand = (0 until 21).map { b =>
        val bits = (0 until 6).map(i => if (production.hyperplanes(b * 6 + i).zip(v).map { case (p, x) => p * x }.sum >= 0.0) '1' else '0')
        s"$b-${bits.mkString}"
      }
      assertEquals(index.bandKeys(v), byHand)
    }
    // production is untouched: the stored 16 x 8 setting and its keys
    assertEquals((production.bands, production.rowsPerBand, production.hyperplanes.size), (16, 8, 128))
    assertEquals(LshIndex.fromDoc(production).bandKeys(clustered(1, 384, 1, seed = 1).head).size, 16)
  }

  test("21 x 6 runs on its own: one eval_runs document per size, with ids none of the registered layouts use") {
    val dir      = dataDir(count = 260, embedded = 240)
    val ctx      = context()
    val written  = mutable.ArrayBuffer.empty[EvalRunDoc]
    val baseline = experiment(dir, n = 200)
    val report1  = EvalRunner.run(Seq(baseline), ctx, repeats = 1, written += _)
    val before   = written.map(d => d._id -> d).toMap
    val candidate = experiment(dir, n = 200, layouts = LshExperiment.CandidateLayouts)
    val report2   = EvalRunner.run(Seq(candidate), ctx, repeats = 3, written += _) // same context: no shared state
    assertEquals(report1.failures ++ report2.failures, Nil)
    assertEquals(written.size, 4)
    val d = written.last
    assertEquals((d.params("bands"), d.params("bitsPerBand"), d.params("planes"), d.params("n")), (21.0, 6.0, 126.0, 200.0))
    assert(!before.contains(d._id), s"${d._id} would replace a registered layout's document")
    assertEquals(d.extraMetrics("latency_repeats"), 3.0)
    assert(d.error >= 0.0 && d.error <= 1.0 && d.extraMetrics("index_bytes") > 0)
    // the other params are the registered ones: same dataset, corpus and queries
    val shared = Seq("n", "queries", "seed", "corpus_from", "corpus_to") ++ days.map(day => s"days_$day")
    assertEquals(shared.map(d.params), shared.map(before.values.head.params))
  }

  test("candidate layouts: 20k and 100k on the registered datasets; the registered experiments keep their three") {
    assertEquals(LshCandidateExperiment.Registered.map(_.n), Seq(20000, 100000))
    LshCandidateExperiment.Registered.zip(LshExperiment.Registered).foreach { case (c, r) =>
      assertEquals(Experiment.problems(c), Nil)
      assertEquals(c.settings.map(p => (p("bands"), p("bitsPerBand"), p("planes"))), Seq((21.0, 6.0, 126.0)))
      assertEquals(c.settings.head - "bands" - "bitsPerBand" - "planes", r.settings.head - "bands" - "bitsPerBand" - "planes")
      assertEquals(r.layouts, LshExperiment.Layouts)
      assert(c.settings.map(_.toMap).toSet.intersect(r.settings.toSet).isEmpty)
    }
    assert(!Experiments.All.exists(_.structure == Structure.Lsh))
    intercept[IllegalArgumentException](new LshExperiment(20000, LshExperiment.Days20k, layouts = Seq((9, 15)))) // 135 > 128 planes
  }

  test("registered on its own: 20k and 100k, three settings each, all valid; not in Experiments.All") {
    assertEquals(Experiments.All.collect { case e: LshExperiment => e }, Nil)
    assert(!Experiments.All.exists(_.structure == Structure.Lsh))
    assertEquals(LshExperiment.Registered.map(_.n), Seq(20000, 100000))
    val expected = Map(
      20000  -> Seq(6654.0, 6751.0, 6595.0),
      100000 -> Seq(33271.0, 33754.0, 32975.0)
    )
    LshExperiment.Registered.foreach { e =>
      assertEquals(Experiment.problems(e), Nil)
      assertEquals(e.settings.size, 3)
      assertEquals(e.metric, ErrorMetric.RecallAt10)
      e.settings.foreach { p =>
        assertEquals(days.map(d => p(s"days_$d")), expected(e.n))
        assertEquals((p("corpus_from"), p("corpus_to"), p("seed"), p("queries")), (20250310.0, 20250312.0, 20261211.0, 1000.0))
      }
    }
  }

  test("the plain accuracy run does not know lsh; the LSH entry point runs only lsh") {
    val e = intercept[IllegalArgumentException](EvalRunner.choose(Experiments.All, Seq("lsh")))
    assert(e.getMessage.contains("No experiment for lsh"), e.getMessage)
    assertEquals(EvalRunner.choose(LshExperiment.Registered, Nil).map(_.structure).distinct, Seq(Structure.Lsh))
  }
}
