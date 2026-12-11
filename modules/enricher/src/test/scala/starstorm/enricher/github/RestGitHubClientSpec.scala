package starstorm.enricher.github

import java.time.{Duration, Instant}

import starstorm.enricher.github.FakeGitHub._

/** RestGitHubClient against a local fake GitHub, with a fake clock (no real waiting). */
class RestGitHubClientSpec extends munit.FunSuite {

  private val start = Instant.parse("2026-12-10T12:00:00Z")

  private val RepoPath   = "/repos/owner/tool"
  private val ReadmePath = "/repos/owner/tool/readme"

  private final class Env(val gh: FakeGitHub, val clock: FakeClock, val client: RestGitHubClient)

  private def withClient(tokens: Seq[String] = Seq("tok-A"))(body: Env => Unit): Unit = {
    val gh    = new FakeGitHub
    val clock = new FakeClock(start)
    val client = new RestGitHubClient(
      tokens,
      apiUrl = gh.url,
      clock = clock,
      sleeper = clock.sleep,
      firstBackoff = Duration.ofSeconds(2),
      maxBackoff = Duration.ofSeconds(5)
    )
    try body(new Env(gh, clock, client))
    finally { client.close(); gh.close() }
  }

  /** munit's `intercept` lets InterruptedException through (it counts it as fatal), so catch it here. */
  private def interrupted(body: => Any): InterruptedException =
    try { body; fail("expected InterruptedException") }
    catch { case e: InterruptedException => Thread.interrupted(); e }

  private val repoOk   = Answer(200, repoJson(Some("A tool"), Seq("cli", "scala")))
  private val readmeOk = Answer(200, "# Tool\n\nÜnïcödé README 🚀")

  test("found: description, topics and the raw README, with 2 calls, the token and the right media types") {
    withClient() { env =>
      env.gh.on(RepoPath, repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assertEquals(
        env.client.fetch("owner/tool"),
        GitHubResult.Found(GitHubRepo(Some("# Tool\n\nÜnïcödé README 🚀"), Some("A tool"), Seq("cli", "scala")))
      )
      assertEquals(env.gh.paths, Vector(RepoPath, ReadmePath))
      assert(env.gh.requests.forall(_.token.contains("tok-A")))
      assertEquals(env.gh.requests.map(_.headers("accept")), Vector("application/vnd.github+json", "application/vnd.github.raw+json"))
      assert(env.gh.requests.forall(_.headers.get("user-agent").contains("starstorm-enricher")))
      assertEquals(env.clock.slept, Vector.empty)
    }
  }

  test("repo exists without a README: readme None; null description and missing topics are empty") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(200, """{"full_name":"x","description":null}"""))
      env.gh.on(ReadmePath, Answer(404, """{"message":"Not Found"}"""))
      assertEquals(env.client.fetch("owner/tool"), GitHubResult.Found(GitHubRepo(None, None, Nil)))
    }
  }

  test("deleted repo (404): NotFound after one call, README not asked") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(404, """{"message":"Not Found"}"""))
      assertEquals(env.client.fetch("owner/tool"), GitHubResult.NotFound)
      assertEquals(env.gh.paths, Vector(RepoPath))
    }
  }

  test("renamed repo (301): NotFound, the redirect is not followed") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(301, """{"message":"Moved Permanently"}""", Map("Location" -> s"${env.gh.url}/repositories/1")))
      env.gh.on("/repositories/1", repoOk)
      assertEquals(env.client.fetch("owner/tool"), GitHubResult.NotFound)
      assertEquals(env.gh.paths, Vector(RepoPath))
    }
  }

  test("blocked repos: 451, and a 403 saying \"Repository access blocked\" or with a block object -> NotFound, no retry") {
    val blocked = Seq(
      Answer(451, """{"message":"Repository access blocked","block":{"reason":"dmca"}}"""),
      Answer(451, ""),
      Answer(403, """{"message":"Repository access blocked","block":{"reason":"tos","created_at":"2025-01-01T00:00:00Z"}}"""),
      Answer(403, """{"message":"Repository access blocked"}"""),
      Answer(403, """{"message":"Access to this repository has been disabled","block":{"reason":"sensitive_data"}}""")
    )
    for (answer <- blocked) {
      withClient() { env =>
        env.gh.on(RepoPath, answer)
        assertEquals(env.client.fetch("owner/tool"), GitHubResult.NotFound, answer.toString)
        assertEquals((env.gh.paths.size, env.clock.slept), (1, Vector.empty[Duration]), answer.toString)
      }
    }
  }

  test("any other 403 is NOT not_found: retried like an outage until GitHub answers") {
    val others = Seq(
      """{"message":"Resource not accessible by personal access token"}""",
      """{"message":"Although you appear to have the correct authorization credentials, the organization has enabled OAuth App access restrictions"}""",
      "",
      "<html>Forbidden</html>"
    )
    for (body <- others) {
      withClient() { env =>
        env.gh.on(RepoPath, Answer(403, body), Answer(403, body), repoOk)
        env.gh.on(ReadmePath, readmeOk)
        assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found], body)
        assertEquals(env.clock.slept, Vector(Duration.ofSeconds(2), Duration.ofSeconds(4)), body)
      }
    }
  }

  test("isBlocked reads only GitHub's blocked-repo answer") {
    def blocked(s: String) = RestGitHubClient.isBlocked(s.getBytes("UTF-8"))
    assert(blocked("""{"message":"Repository access blocked"}"""))
    assert(blocked("""{"message":"x","block":{"reason":"tos"}}"""))
    assert(!blocked("""{"message":"Resource not accessible by integration"}"""))
    assert(!blocked("""{"message":"x","block":"not an object"}"""))
    assert(!blocked("Repository access blocked")) // not JSON
    assert(!blocked(""))
  }

  test("rate limit on one token: the next call uses the other token, no waiting") {
    withClient(tokens = Seq("tok-A", "tok-B")) { env =>
      val reset = start.plusSeconds(600)
      env.gh.on(
        RepoPath,
        Answer(403, """{"message":"API rate limit exceeded"}""", limit(0, reset)),
        repoOk.copy(headers = limit(4000, reset))
      )
      env.gh.on(ReadmePath, readmeOk.copy(headers = limit(3999, reset)))
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.gh.requests.map(_.token.get), Vector("tok-A", "tok-B", "tok-B"))
      assertEquals(env.clock.slept, Vector.empty)
    }
  }

  test("the token with the most calls left is used") {
    withClient(tokens = Seq("tok-A", "tok-B")) { env =>
      val reset = start.plusSeconds(600)
      env.gh.on(RepoPath, repoOk.copy(headers = limit(10, reset)))
      env.gh.on(ReadmePath, readmeOk.copy(headers = limit(5, reset)))
      // 1st call: both unknown -> tok-A (10 left). 2nd: tok-B is unknown, counted as full -> tok-B (5 left).
      // 3rd and 4th: tok-A has more left than tok-B.
      env.client.fetch("owner/tool")
      env.client.fetch("owner/tool")
      assertEquals(env.gh.requests.map(_.token.get), Vector("tok-A", "tok-B", "tok-A", "tok-A"))
    }
  }

  test("all tokens used up: waits until the earliest reset, then goes on (no failure)") {
    withClient(tokens = Seq("tok-A", "tok-B")) { env =>
      val resetA = start.plusSeconds(900)
      val resetB = start.plusSeconds(300)
      env.gh.on(
        RepoPath,
        Answer(403, """{"message":"API rate limit exceeded"}""", limit(0, resetA)),
        Answer(403, """{"message":"API rate limit exceeded"}""", limit(0, resetB)),
        repoOk.copy(headers = limit(5000, resetB.plusSeconds(3600)))
      )
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(301))) // until B's reset, plus a 1 s margin
      assertEquals(env.gh.requests.map(_.token.get), Vector("tok-A", "tok-B", "tok-B", "tok-B"))
    }
  }

  test("secondary rate limit (429 with retry-after): rests that token for the time asked") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(429, """{"message":"You have exceeded a secondary rate limit"}""", Map("retry-after" -> "30")), repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(31)))
    }
  }

  test("secondary rate limit without retry-after (403 'rate limit' message): rests 60 s") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(403, """{"message":"You have exceeded a secondary rate limit."}"""), repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(61)))
    }
  }

  test("5xx: retried with a doubling wait, then succeeds") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(502), Answer(503), repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(2), Duration.ofSeconds(4)))
    }
  }

  test("a long outage (25 x 5xx, on the README too): never given up; waits double up to maxBackoff; then succeeds") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(500), Seq.fill(19)(Answer(503)) :+ repoOk: _*)
      env.gh.on(ReadmePath, Answer(502), Seq.fill(4)(Answer(504)) :+ readmeOk: _*)
      assertEquals(env.client.fetch("owner/tool"), GitHubResult.Found(GitHubRepo(Some("# Tool\n\nÜnïcödé README 🚀"), Some("A tool"), Seq("cli", "scala"))))
      val waits = (2L +: 4L +: Seq.fill(18)(5L)) ++ (2L +: 4L +: Seq.fill(3)(5L)) // each request starts again at 2 s
      assertEquals(env.clock.slept, waits.map(Duration.ofSeconds).toVector)
      assertEquals(env.gh.paths.size, 27)
    }
  }

  test("network down (nothing listening), then GitHub comes back: the same request succeeds") {
    val clock = new FakeClock(start)
    val port  = { val s = new java.net.ServerSocket(0); try s.getLocalPort finally s.close() }
    var gh    = Option.empty[FakeGitHub]
    val sleeper: Duration => Unit = d => {
      clock.sleep(d)
      if (clock.slept.size == 3) { // GitHub is back after the 3rd wait
        val server = new FakeGitHub(port)
        server.on(RepoPath, repoOk)
        server.on(ReadmePath, readmeOk)
        gh = Some(server)
      }
    }
    val client = new RestGitHubClient(Seq("secret-token-123"), apiUrl = s"http://127.0.0.1:$port", clock = clock, sleeper = sleeper)
    try {
      assert(client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(clock.slept.size, 3)
      assertEquals(client.callsMade, 5L) // 3 refused connections, then repo and README
    } finally { client.close(); gh.foreach(_.close()) }
  }

  test("a stop during an outage wait ends fetch with the sleeper's InterruptedException (nothing returned)") {
    val clock = new FakeClock(start)
    var waits = 0
    withClient() { env =>
      val client = new RestGitHubClient(
        Seq("tok-A"),
        apiUrl = env.gh.url,
        clock = clock,
        sleeper = d => { waits += 1; if (waits == 3) throw new InterruptedException("stopping") else clock.sleep(d) }
      )
      try {
        env.gh.on(RepoPath, Answer(503))
        interrupted(client.fetch("owner/tool"))
        assertEquals(env.gh.paths.size, 3)
      } finally client.close()
    }
  }

  test("a 200 that is not JSON is retried, not taken as an empty repo") {
    withClient() { env =>
      env.gh.on(RepoPath, Answer(200, "<html>proxy error</html>"), repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(2)))
    }
  }

  test("outage and rate limit together: waits for both, switches token, never gives up") {
    withClient(tokens = Seq("tok-A", "tok-B")) { env =>
      val reset = start.plusSeconds(600)
      env.gh.on(
        RepoPath,
        Answer(503),
        Answer(403, """{"message":"API rate limit exceeded"}""", limit(0, reset)),
        repoOk.copy(headers = limit(4999, reset))
      )
      env.gh.on(ReadmePath, Answer(500), readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      // 503 (tok-A) -> wait 2 s; rate limit on tok-A -> tok-B at once; README 500 -> wait 2 s; README ok
      assertEquals(env.gh.requests.map(_.token.get), Vector("tok-A", "tok-A", "tok-B", "tok-B", "tok-B"))
      assertEquals(env.clock.slept, Vector(Duration.ofSeconds(2), Duration.ofSeconds(2)))
    }
  }

  test("a refused token (401) is dropped and the next one used; all refused -> NoUsableToken") {
    withClient(tokens = Seq("bad", "good")) { env =>
      env.gh.on(RepoPath, Answer(401, """{"message":"Bad credentials"}"""), repoOk)
      env.gh.on(ReadmePath, readmeOk)
      assert(env.client.fetch("owner/tool").isInstanceOf[GitHubResult.Found])
      assertEquals(env.gh.requests.map(_.token.get), Vector("bad", "good", "good"))
    }
    withClient(tokens = Seq("bad1", "bad2")) { env =>
      env.gh.on(RepoPath, Answer(401, """{"message":"Bad credentials"}"""))
      val e = intercept[NoUsableToken](env.client.fetch("owner/tool"))
      assert(!e.getMessage.contains("bad1") && !e.getMessage.contains("bad2"), e.getMessage)
    }
  }

  test("no token: calls anonymously (no Authorization header)") {
    withClient(tokens = Nil) { env =>
      env.gh.on(RepoPath, repoOk)
      env.gh.on(ReadmePath, readmeOk)
      env.client.fetch("owner/tool")
      assert(env.gh.requests.forall(_.token.isEmpty))
    }
  }

  test("another 4xx (400, 422) is GitHubRejected at once, not retried") {
    for (code <- Seq(400, 422)) {
      withClient() { env =>
        env.gh.on(RepoPath, Answer(code, """{"message":"Bad request"}"""))
        val e = intercept[GitHubRejected](env.client.fetch("owner/tool"))
        assertEquals((e.repo, e.status, env.gh.paths.size, env.clock.slept), ("owner/tool", code, 1, Vector.empty[Duration]))
      }
    }
  }

  test("repo names: owner and name are path-encoded; a malformed name is rejected before any call") {
    withClient() { env =>
      env.gh.on("/repos/own%20er/to%23ol", Answer(404))
      assertEquals(env.client.fetch("own er/to#ol"), GitHubResult.NotFound)
      assertEquals(env.gh.paths, Vector("/repos/own%20er/to%23ol"))
      for (bad <- Seq("noslash", "a/b/c", "/name", "owner/"))
        intercept[IllegalArgumentException](env.client.fetch(bad))
      assertEquals(env.gh.paths.size, 1)
    }
  }

  test("toString never shows a token") {
    val c = new RestGitHubClient(Seq("ghp_secret"))
    try assert(!c.toString.contains("ghp_secret"), c.toString)
    finally c.close()
  }
}
