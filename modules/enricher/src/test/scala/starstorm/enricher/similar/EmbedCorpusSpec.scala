package starstorm.enricher.similar

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import starstorm.common.lsh.LshIndex
import starstorm.enricher.embed.FakeEmbedder

/** The offline tools of the search evaluation (STA-13), with a fake model and small files. */
class EmbedCorpusSpec extends munit.FunSuite {

  /** A corpus file as the batch LshCorpus writes it. */
  private def corpus(dir: Path, descriptions: Seq[(String, String)]): Path = {
    val path   = dir.resolve("corpus.jsonl")
    val header = s"""{"kind":"starstorm-lsh-corpus","version":1,"from":"2025-03-10","to":"2025-03-12","seed":7,"count":${descriptions.size},"days":{}}"""
    val rows = descriptions.zipWithIndex.map { case ((repo, d), i) =>
      s"""{"order":$i,"repo":"$repo","day":"2025-03-10","at":"2025-03-10T10:00:00Z","description":"$d"}"""
    }
    Files.write(path, (header +: rows).mkString("\n").concat("\n").getBytes(StandardCharsets.UTF_8))
    path
  }

  private def queryFile(dir: Path, lines: Seq[String]): Path =
    Files.write(dir.resolve("queries.txt"), lines.mkString("\n").getBytes(StandardCharsets.UTF_8))

  private val repos = Seq(
    "o/pg-mcp"   -> "MCP server for PostgreSQL",
    "o/vector"   -> "vector database in Rust",
    "o/recipes"  -> "cooking recipes",
    "o/discord"  -> "Discord moderation bot",
    "o/unused"   -> "beyond the limit"
  )

  test("embed: the first --limit repos and the queries, exactly as the model gives them, tied to the corpus") {
    val dir      = Files.createTempDirectory("embed")
    val c        = corpus(dir, repos)
    val q        = queryFile(dir, Seq("# a comment", "vector database in Rust", "", "  Discord moderation bot  "))
    val embedder = new FakeEmbedder
    assert(EmbedCorpus.embed(c, limit = 4, q, dir, embedder, model = "fake-model", force = false))
    val e = EmbeddingFile.read(dir.resolve("embeddings.bin"))
    assertEquals(e.texts.toSeq, repos.take(4).map(_._1))
    assertEquals(e.header, EmbeddingFile.Header(EmbeddingFile.Repos, 4, 384, EmbedCorpus.sha256(c), "fake-model"))
    assert(e.vectors(1).sameElements(new FakeEmbedder().embed("vector database in Rust")))
    val qs = EmbeddingFile.read(dir.resolve("queries.bin"))
    assertEquals(qs.texts.toSeq, Seq("vector database in Rust", "Discord moderation bot")) // trimmed; comments and blanks skipped
    assertEquals(qs.header.kind, EmbeddingFile.Queries)
    assert(!embedder.calls.contains("beyond the limit"))
  }

  test("embed: kept when already done, refused when different, replaced only with --force") {
    val dir = Files.createTempDirectory("embed")
    val c   = corpus(dir, repos)
    val q   = queryFile(dir, Seq("vector database in Rust"))
    assert(EmbedCorpus.embed(c, 3, q, dir, new FakeEmbedder, "m", force = false))
    val before = EmbedCorpus.sha256(dir.resolve("embeddings.bin"))
    val again  = new FakeEmbedder
    assert(!EmbedCorpus.embed(c, 3, q, dir, again, "m", force = false))
    assertEquals(again.calls, Vector.empty) // nothing embedded again
    val e = intercept[IllegalStateException](EmbedCorpus.embed(c, 4, q, dir, new FakeEmbedder, "m", force = false))
    assert(e.getMessage.contains("--force"), e.getMessage)
    intercept[IllegalStateException](EmbedCorpus.embed(c, 3, q, dir, new FakeEmbedder, "other-model", force = false))
    assertEquals(EmbedCorpus.sha256(dir.resolve("embeddings.bin")), before)
    assert(EmbedCorpus.embed(c, 4, q, dir, new FakeEmbedder, "m", force = true))
    assertEquals(EmbeddingFile.header(dir.resolve("embeddings.bin")).count, 4)
  }

  test("embed: a corpus smaller than --limit is refused, not embedded partly") {
    val dir = Files.createTempDirectory("embed")
    val e   = intercept[IllegalStateException](EmbedCorpus.embed(corpus(dir, repos), 6, queryFile(dir, Seq("x")), dir, new FakeEmbedder, "m", force = false))
    assert(e.getMessage.contains("fewer than --limit=6"), e.getMessage)
    assert(!Files.exists(dir.resolve("embeddings.bin")))
  }

  test("judge: top 5 per query with the real SimilarRepos, an empty relevant column, never over existing judgments") {
    val dir = Files.createTempDirectory("embed")
    val c   = corpus(dir, repos)
    val q   = queryFile(dir, Seq("vector database in Rust", "Discord moderation bot"))
    EmbedCorpus.embed(c, 5, q, dir, new FakeEmbedder, "m", force = false)
    val out = dir.resolve("judgments.tsv")
    EmbedCorpus.judge(dir, n = 5, LshIndex.create(20261207L), out, force = false)
    val lines = new String(Files.readAllBytes(out), StandardCharsets.UTF_8).split("\n").toSeq
    assertEquals(lines.head, EmbedCorpus.JudgmentColumns.mkString("\t"))
    val first = lines.tail.map(_.split("\t", -1).toSeq).filter(_(2) == "1")
    // each query's text equals one repo's description, so that repo is first with cosine 1
    assertEquals(first.map(f => (f(0), f(3), f(4), f(5), f(7))), Seq(("1", "o/vector", "1.0000", "description only", ""), ("2", "o/discord", "1.0000", "description only", "")))
    assert(lines.tail.forall(_.split("\t", -1).length == 8))
    intercept[IllegalStateException](EmbedCorpus.judge(dir, n = 5, LshIndex.create(20261207L), out, force = false))
    intercept[IllegalStateException](EmbedCorpus.judge(dir, n = 6, LshIndex.create(20261207L), dir.resolve("other.tsv"), force = false))
  }

  private def judgments(dir: Path, rows: Seq[(Int, String, Int, String)]): Path = {
    val lines = EmbedCorpus.JudgmentColumns.mkString("\t") +: rows.map { case (id, query, rank, rel) =>
      Seq(id.toString, query, rank.toString, s"o/r$rank", "0.5000", "README", "about it", rel).mkString("\t")
    }
    Files.write(dir.resolve("j.tsv"), lines.mkString("\n").getBytes(StandardCharsets.UTF_8))
  }

  test("precision@5: relevant ÷ 5 per query (missing ranks not relevant), the mean, written between the markers") {
    val dir = Files.createTempDirectory("embed")
    val j = judgments(
      dir,
      (1 to 5).map(r => (1, "rust cli", r, if (r <= 3) "1" else "0")) ++ (1 to 2).map(r => (2, "discord bot", r, "1"))
    )
    val report = Files.write(dir.resolve("report.md"), s"# Report\n\nbefore\n${EmbedCorpus.PrecisionStart}\nold\n${EmbedCorpus.PrecisionEnd}\nafter\n".getBytes(StandardCharsets.UTF_8))
    val table  = EmbedCorpus.precision(j, report)
    assert(table.contains("| 1 | rust cli | 3 of 5 | 0.60 |"), table)
    assert(table.contains("| 2 | discord bot | 2 of 5 | 0.40 |"), table)
    assert(table.contains("**0.50**"), table)
    val text = new String(Files.readAllBytes(report), StandardCharsets.UTF_8)
    assert(text.startsWith("# Report\n\nbefore\n") && text.endsWith(s"${EmbedCorpus.PrecisionEnd}\nafter\n") && !text.contains("old"), text)
  }

  test("precision@5 refuses unjudged results, bad ranks and a report without markers") {
    val dir = Files.createTempDirectory("embed")
    val e   = intercept[IllegalArgumentException](EmbedCorpus.readJudgments(judgments(dir, Seq((1, "q", 1, "1"), (1, "q", 2, "")))))
    assert(e.getMessage.contains("1 results are not judged yet"), e.getMessage)
    intercept[IllegalArgumentException](EmbedCorpus.readJudgments(judgments(dir, Seq((1, "q", 1, "1"), (1, "q", 1, "0")))))
    intercept[IllegalArgumentException](EmbedCorpus.readJudgments(judgments(dir, Seq((1, "q", 6, "1")))))
    val report = Files.write(dir.resolve("r.md"), "no markers".getBytes(StandardCharsets.UTF_8))
    intercept[IllegalArgumentException](EmbedCorpus.precision(judgments(dir, Seq((1, "q", 1, "1"))), report))
  }

  test("the corpus candidate source: any shared key, each repo once, the excluded repo left out") {
    val index = LshIndex.create(20261207L)
    val e     = new FakeEmbedder
    val v     = Seq("a", "b", "c").map(t => e.embed(t).toArray).toArray
    val src   = new EmbedCorpus.CorpusCandidates(index, Array("o/a", "o/twin", "o/c"), Array(v(0), v(0), v(2)))
    val keys  = index.bandKeys(v(0))
    assertEquals(src.candidates(keys ++ keys, exclude = Some("o/a")).map(_.repo), Seq("o/twin"))
    assertEquals(src.candidates(Seq("99-x"), None), Nil)
    assertEquals(src.source("o/missing"), SourceRepo.Unknown)
  }

  test("options") {
    val o = EmbedCorpus.parseOptions(Seq("--limit=10", "--force", "--out-dir=x"))
    assertEquals((o.int("limit", 1), o.flag("force"), o.path("out-dir", null).toString, o.int("n", 7)), (10, true, "x", 7))
    intercept[IllegalArgumentException](EmbedCorpus.parseOptions(Seq("loose")))
  }
}
