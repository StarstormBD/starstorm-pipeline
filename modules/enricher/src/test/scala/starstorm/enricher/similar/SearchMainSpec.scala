package starstorm.enricher.similar

import starstorm.enricher.similar.SearchMain.{Search, Similar}

/** The search CLI's arguments and output (no MongoDB, no model). */
class SearchMainSpec extends munit.FunSuite {

  test("parse: search joins the remaining words into one query") {
    assertEquals(SearchMain.parse(Seq("search", "vector", "database", "in", "rust")), Right(Search("vector database in rust")))
    assertEquals(SearchMain.parse(Seq("search", "  mcp server  ")), Right(Search("mcp server")))
  }

  test("parse: similar takes exactly one owner/name") {
    assertEquals(SearchMain.parse(Seq("similar", "microsoft/typescript-go")), Right(Similar("microsoft/typescript-go")))
    assert(SearchMain.parse(Seq("similar")).left.exists(_.contains("needs a repo name")))
    assert(SearchMain.parse(Seq("similar", "a/b", "c/d")).left.exists(_.contains("exactly one")))
  }

  test("parse: wrong arguments give a message") {
    assert(SearchMain.parse(Nil).left.exists(_.contains("no command")))
    assert(SearchMain.parse(Seq("search")).left.exists(_.contains("needs a query")))
    assert(SearchMain.parse(Seq("search", "  ")).left.exists(_.contains("needs a query")))
    assert(SearchMain.parse(Seq("find", "x")).left.exists(_.contains("unknown command 'find'")))
    Seq("typescript-go", "a/b/c", "/b", "a/", "a b/c").foreach { bad =>
      assert(SearchMain.parse(Seq("similar", bad)).left.exists(_.contains("owner/name")), bad)
    }
  }

  test("isRepoName") {
    assert(SearchMain.isRepoName("o/n"))
    assert(SearchMain.isRepoName("my-org/my.repo_2"))
    assert(!SearchMain.isRepoName("o"))
    assert(!SearchMain.isRepoName("o//n"))
    assert(!SearchMain.isRepoName("o/n\t"))
  }

  private val results = Seq(
    SimilarRepo("qdrant/qdrant", 0.71234, "readme"),
    SimilarRepo("o/vec", 0.5, "description")
  )

  test("search output: rank, repo, exact score with 4 decimals and the label, aligned") {
    assertEquals(
      SearchMain.formatSearch("vector database", results),
      """Top 2 for "vector database":
        | 1. qdrant/qdrant  0.7123  README
        | 2. o/vec          0.5000  description only""".stripMargin
    )
  }

  test("search output with no results: a clear message") {
    assertEquals(SearchMain.formatSearch("zzz", Nil), """No searchable repo is similar to "zzz".""")
  }

  test("similar output: results, empty, unknown repo, repo without an embedding") {
    assertEquals(
      SearchMain.formatSimilar("o/me", SimilarLookup.Found(results.take(1))),
      "Top 1 similar to o/me:\n 1. qdrant/qdrant  0.7123  README"
    )
    assertEquals(SearchMain.formatSimilar("o/me", SimilarLookup.Found(Nil)), "No searchable repo is similar to o/me.")
    assertEquals(SearchMain.formatSimilar("o/x", SimilarLookup.UnknownRepo), "o/x is not in repos.")
    assert(SearchMain.formatSimilar("o/x", SimilarLookup.NotSearchable).startsWith("o/x has no embedding yet"))
  }

  test("failure message: the exception's message, or its class name when it has none") {
    assertEquals(SearchMain.failureMessage(new IllegalStateException("no lsh_config document yet")), "Search failed: no lsh_config document yet")
    assertEquals(SearchMain.failureMessage(new NullPointerException()), "Search failed: java.lang.NullPointerException")
    assertEquals(SearchMain.failureMessage(new RuntimeException("  ")), "Search failed: java.lang.RuntimeException")
    assert(!SearchMain.failureMessage(new RuntimeException(null: String)).contains("null"))
  }

  test("ten results are numbered 1 to 10, the score never in a locale's decimal comma") {
    val ten   = (1 to 10).map(i => SimilarRepo(s"o/r$i", 1.0 / i, "readme"))
    val lines = SearchMain.table(ten).split("\n")
    assertEquals(lines.length, 10)
    assert(lines.head.startsWith(" 1. o/r1 "), lines.head)
    assert(lines.last.startsWith("10. o/r10"), lines.last)
    assert(lines(1).contains("0.5000"), lines(1))
    assertEquals(SearchMain.table(Nil), "")
  }
}
