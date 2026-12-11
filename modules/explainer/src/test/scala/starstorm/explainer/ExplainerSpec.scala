package starstorm.explainer

import java.time.{Clock, Duration, Instant, ZoneOffset}

import scala.collection.mutable

import starstorm.common.model.{AlertCategory, AlertExplanation, EnrichStatus}
import starstorm.explainer.llm.{Explanation, LlmClient, LlmResult, RepoText}

/** The explainer's list (F10): US3 scenarios 4 and 5, and the waits around it. No Kafka, MongoDB or HTTP. */
class ExplainerSpec extends munit.FunSuite {

  /** A clock the test moves; the explainer's waits move it too instead of sleeping. */
  final class TestClock(var now: Instant = Instant.parse("2026-12-11T10:00:00Z")) extends Clock {
    override def getZone: java.time.ZoneId = ZoneOffset.UTC
    override def withZone(z: java.time.ZoneId): Clock = this
    override def instant(): Instant = now
    def advance(d: Duration): Unit    = now = now.plus(d)
  }

  final class FakeAlerts(ids: (String, String)*) extends AlertStore {
    val saved                                   = mutable.LinkedHashMap.empty[String, AlertExplanation]
    var existing: Set[String]                   = ids.map(_._1).toSet
    def unexplained(): Seq[PendingAlert]        = ids.collect { case (id, repo) if !saved.contains(id) => PendingAlert(id, repo) }
    def save(e: AlertExplanation): Boolean      = existing(e._id) && { saved(e._id) = e; true }
  }

  final class FakeRepos(records: (String, RepoRecord)*) extends RepoTexts {
    val byRepo                                  = mutable.Map(records: _*)
    def lookup(repo: String): Option[RepoRecord] = byRepo.get(repo)
  }

  /** Answers from a script, one per call; the last one repeats. Records what it was asked. */
  final class ScriptedLlm(script: LlmResult*) extends LlmClient {
    val asked                                    = mutable.Buffer.empty[RepoText]
    private var i                                = 0
    def explain(text: RepoText): LlmResult = { asked += text; val r = script(math.min(i, script.size - 1)); i += 1; r }
  }

  private def fetched(repo: String, readme: Option[String] = Some("# README"), description: Option[String] = None) =
    repo -> RepoRecord(Some(EnrichStatus.Fetched), RepoText(repo, readme, description, Seq.empty))

  private val devTool = LlmResult.Explained(Explanation(AlertCategory.DevTool, "A fast type checker everyone is trying."))

  private def explainer(llm: LlmClient, alerts: FakeAlerts, repos: FakeRepos, clock: TestClock) =
    new Explainer(llm, alerts, repos, clock, sleeper = clock.advance, minInterval = Duration.ofSeconds(2))

  test("US3 scenario 5: an alerted repo with a README gets exactly one category from the list and a reason") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x")
    val e      = explainer(new ScriptedLlm(devTool), alerts, new FakeRepos(fetched("a/x")), clock)
    e.refresh()
    assertEquals(e.step(), 1)
    val saved = alerts.saved("a/x|t1")
    assertEquals((saved.category, saved.reason, saved.explainedAt), (AlertCategory.DevTool, "A fast type checker everyone is trying.", clock.now))
    assert(AlertCategory.All(saved.category))
    assertEquals(e.pending, Nil)
  }

  test("US3 scenario 4: with the LLM off alerts wait without a reason; turned back on, they get one") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x", "b/y|t1" -> "b/y")
    val repos  = new FakeRepos(fetched("a/x"), fetched("b/y"))
    val off    = explainer(starstorm.explainer.llm.NoopLlmClient, alerts, repos, clock)
    off.refresh()
    assertEquals(off.step(), 0)
    assertEquals(alerts.saved.size, 0)
    assertEquals(off.pending.size, 2)

    // the service restarted with llm.provider = groq: the alerts still lacking a reason are found and explained
    val on = explainer(new ScriptedLlm(devTool), alerts, repos, clock)
    assertEquals(on.refresh(), 2)
    assertEquals(on.step(), 2)
    assertEquals(alerts.saved.keySet, Set("a/x|t1", "b/y|t1"))
  }

  test("US3 scenario 4: an LLM that is down pauses every call, keeps the alerts, and fills them in when it's back") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x", "b/y|t1" -> "b/y")
    val llm    = new ScriptedLlm(LlmResult.Unavailable("HTTP 503"), LlmResult.Unavailable("rate limit", Some(Duration.ofSeconds(30))), devTool)
    val e      = explainer(llm, alerts, new FakeRepos(fetched("a/x"), fetched("b/y")), clock)
    e.refresh()
    assertEquals(e.step(), 0)
    assertEquals(llm.asked.size, 1, "the first failure stops the step")
    assertEquals(e.step(), 0, "paused for 10 s")
    assertEquals(llm.asked.size, 1)
    clock.advance(Duration.ofSeconds(10))
    assertEquals(e.step(), 0) // rate limit: paused for the 30 s Groq asked for
    clock.advance(Duration.ofSeconds(29))
    assertEquals(e.step(), 0)
    assertEquals(llm.asked.size, 2)
    clock.advance(Duration.ofSeconds(1))
    assertEquals(e.step(), 2)
    assertEquals(alerts.saved.size, 2)
    assertEquals(e.totals("failed calls"), 2L)
  }

  test("no README: the description is used; a repo with neither stays without a reason and isn't asked about") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("d/x|t1" -> "d/x", "n/x|t1" -> "n/x")
    val llm    = new ScriptedLlm(devTool)
    val repos  = new FakeRepos(fetched("d/x", readme = None, description = Some("A CLI for X")), fetched("n/x", readme = None))
    val e      = explainer(llm, alerts, repos, clock)
    e.refresh()
    assertEquals(e.step(), 1)
    assertEquals(llm.asked.map(t => (t.repo, t.readme, t.description)).toList, List(("d/x", None, Some("A CLI for X"))))
    assertEquals(e.pending, Nil)
    assertEquals(e.totals("no text"), 1L)
  }

  test("a repo the enricher hasn't fetched yet waits for its README; after 30 minutes the description is used") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x")
    val repos  = new FakeRepos("a/x" -> RepoRecord(Some(EnrichStatus.Pending), RepoText("a/x", None, Some("desc"), Seq.empty)))
    val llm    = new ScriptedLlm(devTool)
    val e      = explainer(llm, alerts, repos, clock)
    e.refresh()
    assertEquals(e.step(), 0)
    clock.advance(Duration.ofMinutes(1))
    repos.byRepo ++= Seq(fetched("a/x", readme = Some("# The README"), description = Some("desc")))
    assertEquals(e.step(), 1)
    assertEquals(llm.asked.map(_.readme).toList, List(Some("# The README")))

    val late  = new FakeAlerts("b/y|t1" -> "b/y")
    val stuck = new FakeRepos("b/y" -> RepoRecord(None, RepoText("b/y", None, Some("only a description"), Seq.empty)))
    val e2    = explainer(new ScriptedLlm(devTool), late, stuck, clock)
    e2.refresh()
    (1 to 29).foreach { _ => clock.advance(Duration.ofMinutes(1)); assertEquals(e2.step(), 0) }
    clock.advance(Duration.ofMinutes(1))
    assertEquals(e2.step(), 1)
  }

  test("one call per repo: a repo's next alert reuses the answer; calls are at least 2 s apart") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x", "a/x|t2" -> "a/x", "b/y|t1" -> "b/y")
    val llm    = new ScriptedLlm(devTool)
    val e      = explainer(llm, alerts, new FakeRepos(fetched("a/x"), fetched("b/y")), clock)
    val start  = clock.now
    e.refresh()
    assertEquals(e.step(), 3)
    assertEquals(llm.asked.map(_.repo).toList, List("a/x", "b/y"))
    assertEquals(Duration.between(start, clock.now), Duration.ofSeconds(2))
  }

  test("an answer off the list is asked again later, and given up after 3") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x")
    val llm    = new ScriptedLlm(LlmResult.Invalid("category 'game' is not on the list"))
    val e      = explainer(llm, alerts, new FakeRepos(fetched("a/x")), clock)
    e.refresh()
    (1 to 3).foreach { _ => e.step(); clock.advance(Duration.ofMinutes(1)) }
    assertEquals(llm.asked.size, 3)
    assertEquals(e.pending, Nil)
    assertEquals(alerts.saved.size, 0)
    assertEquals(e.totals("gave up"), 1L)
  }

  test("an alert Q2 hasn't written yet is kept and saved later; an alert from Kafka is added once") {
    val clock  = new TestClock
    val alerts = new FakeAlerts("a/x|t1" -> "a/x")
    alerts.existing = Set.empty
    val e = explainer(new ScriptedLlm(devTool), alerts, new FakeRepos(fetched("a/x")), clock)
    e.add(PendingAlert("a/x|t1", "a/x"))
    e.add(PendingAlert("a/x|t1", "a/x"))
    assertEquals(e.step(), 0)
    assertEquals(e.pending.size, 1)
    alerts.existing = Set("a/x|t1")
    clock.advance(Duration.ofMinutes(1))
    assertEquals(e.step(), 1)
  }
}
