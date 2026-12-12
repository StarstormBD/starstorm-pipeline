package starstorm.enricher.similar

import java.nio.file.{Files, Path, Paths}

import starstorm.common.lsh.LshIndex
import starstorm.common.model.TextSource
import starstorm.enricher.embed.MiniLmEmbedder

/** Search with the real all-MiniLM-L6-v2 model and the production LSH setting (16 bands × 8 bits, the
  * configured seed). Skipped unless the model files exist in `STARSTORM_MODEL_DIR` (default
  * `data/models/all-MiniLM-L6-v2`, relative to the repo root). The repos are stored as the enricher stores
  * them: their text embedded, band keys from the same index.
  */
class SimilarReposModelSpec extends munit.FunSuite {

  private val modelDir: Path = Paths.get(sys.env.getOrElse("STARSTORM_MODEL_DIR", "data/models/all-MiniLM-L6-v2"))

  private val modelPresent =
    Files.isRegularFile(modelDir.resolve(MiniLmEmbedder.ModelFile)) &&
      Files.isRegularFile(modelDir.resolve(MiniLmEmbedder.TokenizerFile))

  private var embedder: MiniLmEmbedder = _

  override def beforeAll(): Unit = if (modelPresent) embedder = MiniLmEmbedder.load(modelDir)
  override def afterAll(): Unit  = if (embedder != null) embedder.close()

  private def needsModel(): Unit = assume(modelPresent, s"model files not found in $modelDir")

  private val index = LshIndex.create(seed = 20261207L)

  private val repos = Seq(
    "acme/pg-mcp"        -> ("A Model Context Protocol (MCP) server for PostgreSQL databases", TextSource.Description),
    "acme/mcp-sqlite"    -> ("MCP server that lets AI assistants query SQLite databases", TextSource.Readme),
    "acme/rust-vectordb" -> ("A fast vector database written in Rust for similarity search", TextSource.Readme),
    "acme/react-buttons" -> ("A collection of accessible React button components", TextSource.Description),
    "acme/k8s-operator"  -> ("Kubernetes operator for managing Redis clusters", TextSource.Readme),
    "acme/recipes"       -> ("My personal collection of cooking recipes", TextSource.Description)
  )

  private def corpus(): InMemoryCandidateSource = {
    val src = new InMemoryCandidateSource()
    repos.foreach { case (repo, (text, source)) =>
      val v = embedder.embed(text)
      src.add(repo, v, source, index.bandKeys(v))
    }
    src
  }

  test("a free-text query finds the repos about it first, with their labels") {
    needsModel()
    val results = new SimilarRepos(index, corpus()).search("MCP server for databases", embedder)
    assert(results.nonEmpty)
    assertEquals(results.take(2).map(_.repo).toSet, Set("acme/pg-mcp", "acme/mcp-sqlite"), results.toString)
    assertEquals(results.find(_.repo == "acme/pg-mcp").map(_.label), Some("description only"))
    assertEquals(results.find(_.repo == "acme/mcp-sqlite").map(_.label), Some("README"))
    assert(results.map(_.score) == results.map(_.score).sorted.reverse, "best first")
  }

  test("similar repos of an MCP server: the other MCP server first, never itself") {
    needsModel()
    val SimilarLookup.Found(results) = new SimilarRepos(index, corpus()).similarTo("acme/pg-mcp")
    assertEquals(results.headOption.map(_.repo), Some("acme/mcp-sqlite"), results.toString)
    assert(!results.exists(_.repo == "acme/pg-mcp"))
  }
}
