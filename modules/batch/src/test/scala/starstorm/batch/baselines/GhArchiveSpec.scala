package starstorm.batch.baselines

import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.zip.GZIPOutputStream

import starstorm.common.model.{GhEvent, RefType}

import Ev.at

/** Reading raw GH Archive lines gives the same events as the producer's Trim. */
class GhArchiveSpec extends SparkSuite {

  // Shaped like real GH Archive lines (fields we don't use included), with made-up users.
  private val lines = Seq(
    """{"id":"1","type":"WatchEvent","actor":{"id":11,"login":"alice","display_login":"alice"},"repo":{"id":21,"name":"a/x","url":"https://api.github.com/repos/a/x"},"payload":{"action":"started"},"public":true,"created_at":"2025-03-10T15:00:00Z"}""",
    """{"id":"2","type":"CreateEvent","actor":{"id":12,"login":"bob"},"repo":{"id":22,"name":"bob/web"},"payload":{"ref":null,"ref_type":"repository","master_branch":"main","description":"my new website","pusher_type":"user"},"public":true,"created_at":"2025-03-10T15:00:01Z"}""",
    """{"id":"3","type":"CreateEvent","actor":{"id":12,"login":"bob"},"repo":{"id":22,"name":"bob/web"},"payload":{"ref":"dev","ref_type":"branch","master_branch":"main","description":null,"pusher_type":"user"},"public":true,"created_at":"2025-03-10T15:00:02Z"}""",
    """{"id":"4","type":"ForkEvent","actor":{"id":13,"login":"carol"},"repo":{"id":21,"name":"a/x"},"payload":{"forkee":{"id":99,"name":"x","description":"a fork"}},"public":true,"created_at":"2025-03-10T15:00:03Z"}""",
    """{"id":"5","type":"WatchEvent","repo":{"id":21,"name":"a/x"},"payload":{"action":"started"},"created_at":"2025-03-10T15:00:04Z"}""", // no actor
    """not json at all""",
    ""
  )

  private def gzip(dir: Path, name: String, content: Seq[String]): Path = {
    val file   = dir.resolve(name)
    val writer = new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8)
    try content.foreach(l => writer.write(l + "\n"))
    finally writer.close()
    file
  }

  test("raw lines become GhEvents with the contract's fields; bad lines are dropped") {
    val dir    = Files.createTempDirectory("gharchive")
    val file   = gzip(dir, "2025-03-10-15.json.gz", lines)
    val events = GhArchive.read(spark, Seq(file.toString)).collect().sortBy(_.id).toSeq

    assertEquals(
      events,
      Seq(
        GhEvent("1", "WatchEvent", "a/x", "alice", at("2025-03-10T15:00:00")),
        GhEvent("2", "CreateEvent", "bob/web", "bob", at("2025-03-10T15:00:01"), Some(RefType.Repository), Some("my new website")),
        GhEvent("3", "CreateEvent", "bob/web", "bob", at("2025-03-10T15:00:02"), Some(RefType.Branch), None),
        GhEvent("4", "ForkEvent", "a/x", "carol", at("2025-03-10T15:00:03")) // forkee's description is not ours
      )
    )
  }

  test("several hour files are read together") {
    val dir = Files.createTempDirectory("gharchive")
    val a   = gzip(dir, "2025-03-10-0.json.gz", lines.take(1))
    val b   = gzip(dir, "2025-03-10-1.json.gz", lines.slice(3, 4))
    assertEquals(GhArchive.read(spark, Seq(a.toString, b.toString)).collect().map(_.id).sorted.toSeq, Seq("1", "4"))
  }
}
