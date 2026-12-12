package starstorm.batch.eval

import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.{Instant, LocalDate}
import java.util.zip.GZIPOutputStream

import starstorm.batch.baselines.SparkSuite
import starstorm.common.model.{EnrichReason, RepoToEnrich}

/** The LSH corpus (STA-13): Q1's description-only repos, the last request per repo, a stratified order. */
class LshCorpusSpec extends SparkSuite {

  private def create(id: String, repo: String, actor: String, time: String, refType: String, description: String): String = {
    val desc = if (description == null) "null" else "\"" + description + "\""
    s"""{"id":"$id","type":"CreateEvent","actor":{"login":"$actor"},"repo":{"name":"$repo"},"payload":{"ref_type":"$refType","description":$desc},"created_at":"${time}Z"}"""
  }

  private def gzip(dir: Path, name: String, lines: Seq[String]): Path = {
    val file = dir.resolve(name)
    val w    = new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8)
    try lines.foreach(l => w.write(l + "\n"))
    finally w.close()
    file
  }

  test("Q1's rules: repository CreateEvents with a description, no bots, each event once; the last request per repo") {
    val dir = Files.createTempDirectory("lshcorpus")
    val day10 = gzip(
      dir,
      "2025-03-10-23.json.gz",
      Seq(
        create("1", "a/tool", "alice", "2025-03-10T23:00:00", "repository", "first description"),
        create("2", "b/bot-made", "renovate[bot]", "2025-03-10T23:01:00", "repository", "made by a bot"),
        create("3", "c/blank", "carol", "2025-03-10T23:02:00", "repository", "   "),
        create("4", "d/none", "dave", "2025-03-10T23:03:00", "repository", null),
        create("5", "e/branch", "erin", "2025-03-10T23:04:00", "branch", "a branch, not a repo"),
        create("6", "f/web", "frank", "2025-03-10T23:05:00", "repository", "my website"),
        create("6", "f/web", "frank", "2025-03-10T23:05:00", "repository", "my website") // same event twice
      )
    )
    val day11 = gzip(
      dir,
      "2025-03-11-0.json.gz",
      Seq(
        create("7", "a/tool", "alice", "2025-03-11T00:30:00", "repository", "second description"), // re-created: wins
        create("8", "g/same-time", "gina", "2025-03-11T00:40:00", "repository", "alpha"),
        create("9", "g/same-time", "gina", "2025-03-11T00:40:00", "repository", "beta") // same time: Z-to-A tie rule
      )
    )
    val requests = LshCorpus.requests(spark, Seq(day10.toString, day11.toString))
    assertEquals(requests.count(), 5L) // 1, 6, 7, 8, 9
    val last = LshCorpus.lastRequests(requests).map(r => r.repo -> (r.description.get, r.at)).toMap
    assertEquals(last.keySet, Set("a/tool", "f/web", "g/same-time"))
    assertEquals(last("a/tool"), ("second description", Instant.parse("2025-03-11T00:30:00Z")))
    assertEquals(last("g/same-time")._1, "beta")
    val rows = LshCorpus.stratifiedOrder(LshCorpus.lastRequests(requests), seed = 1)
    assertEquals(rows.find(_.repo == "a/tool").map(_.day), Some("2025-03-11")) // the stratum is the last request's day
  }

  private def request(repo: String, day: String): RepoToEnrich =
    RepoToEnrich(repo, EnrichReason.DescriptionOnly, Some(s"about $repo"), Instant.parse(s"${day}T12:00:00Z"))

  /** 30 repos on day 10, 10 on day 11, 20 on day 12. */
  private val requests = (1 to 30).map(i => request(f"x/r$i%02d", "2025-03-10")) ++
    (1 to 10).map(i => request(f"y/r$i%02d", "2025-03-11")) ++
    (1 to 20).map(i => request(f"z/r$i%02d", "2025-03-12"))

  test("stratified order: every prefix holds each day in proportion to its actual size, within 1") {
    val rows = LshCorpus.stratifiedOrder(requests, seed = 7)
    assertEquals(rows.map(_.order), (0 until 60).toVector)
    assertEquals(LshCorpus.daysIn(rows, 60), Map("2025-03-10" -> 30, "2025-03-11" -> 10, "2025-03-12" -> 20))
    (1 to 60).foreach { n =>
      val days = LshCorpus.daysIn(rows, n)
      Seq("2025-03-10" -> 30, "2025-03-11" -> 10, "2025-03-12" -> 20).foreach { case (d, size) =>
        val expected = n * size / 60.0
        assert(math.abs(days.getOrElse(d, 0) - expected) <= 1.0, s"n=$n $d: ${days.getOrElse(d, 0)} vs $expected")
      }
    }
  }

  test("stratified order: reproducible for a seed, whatever order the requests come in; another seed differs") {
    val a = LshCorpus.stratifiedOrder(requests, seed = 7)
    assertEquals(LshCorpus.stratifiedOrder(scala.util.Random.shuffle(requests), seed = 7), a)
    assertNotEquals(LshCorpus.stratifiedOrder(requests, seed = 8).map(_.repo), a.map(_.repo))
  }

  test("a smaller dataset is a prefix of a larger one (20k ⊂ 100k)") {
    val rows = LshCorpus.stratifiedOrder(requests, seed = 7)
    assert(rows.take(20).map(_.repo).toSet.subsetOf(rows.take(50).map(_.repo).toSet))
  }

  test("write and read back; an existing corpus is never replaced without --force") {
    val dir    = Files.createTempDirectory("lshcorpus")
    val out    = dir.resolve("eval/lsh/corpus.jsonl")
    val rows   = LshCorpus.stratifiedOrder(requests, seed = 7)
    val header = LshCorpus.headerOf(LshCorpus.Options(seed = 7, out = out), rows)
    LshCorpus.write(out, header, rows, force = false)
    assertEquals(LshCorpus.read(out), (header, rows))
    val sha = LshCorpus.sha256(out)
    val e   = intercept[IllegalStateException](LshCorpus.write(out, header, rows, force = false))
    assert(e.getMessage.contains("--force"), e.getMessage)
    assertEquals(LshCorpus.sha256(out), sha) // untouched
    LshCorpus.write(out, header, rows.reverse.zipWithIndex.map { case (r, i) => r.copy(order = i) }, force = true)
    assertNotEquals(LshCorpus.sha256(out), sha)
    assert(!Files.exists(out.resolveSibling("corpus.jsonl.part")))
  }

  test("read refuses a corpus whose rows don't match its header") {
    val dir  = Files.createTempDirectory("lshcorpus")
    val out  = dir.resolve("corpus.jsonl")
    val rows = LshCorpus.stratifiedOrder(requests, seed = 7)
    LshCorpus.write(out, LshCorpus.headerOf(LshCorpus.Options(), rows).copy(count = 59), rows.take(59), force = false)
    val lines = new String(Files.readAllBytes(out), StandardCharsets.UTF_8).split("\n").toSeq
    Files.write(out, (lines.head.replace("\"count\":59", "\"count\":60") +: lines.tail).mkString("\n").getBytes(StandardCharsets.UTF_8))
    intercept[IllegalArgumentException](LshCorpus.read(out))
  }

  test("hour files: all 24 of every day, or a clear error naming the download command") {
    val dir = Files.createTempDirectory("lshcorpus")
    (0 until 24).foreach(h => Files.createFile(dir.resolve(s"2025-03-10-$h.json.gz")))
    (0 until 23).foreach(h => Files.createFile(dir.resolve(s"2025-03-11-$h.json.gz")))
    assertEquals(LshCorpus.hourFiles(dir, LocalDate.parse("2025-03-10"), LocalDate.parse("2025-03-10")).size, 24)
    val e = intercept[IllegalArgumentException](LshCorpus.hourFiles(dir, LocalDate.parse("2025-03-10"), LocalDate.parse("2025-03-11")))
    assert(e.getMessage.contains("1 of 48 hour files missing") && e.getMessage.contains("2025-03-11-23.json.gz"), e.getMessage)
    assert(e.getMessage.contains("download-data.sh"), e.getMessage)
  }

  test("arguments") {
    val o = LshCorpus.parseArgs(Seq("--from=2025-03-11", "--to=2025-03-12", "--seed=5", "--out=x/c.jsonl", "--force"))
    assertEquals((o.from.toString, o.to.toString, o.seed, o.out.toString, o.force), ("2025-03-11", "2025-03-12", 5, "x/c.jsonl", true))
    assertEquals(LshCorpus.parseArgs(Nil).seed, LshCorpus.SampleSeed)
    intercept[IllegalArgumentException](LshCorpus.parseArgs(Seq("--bogus")))
  }
}
