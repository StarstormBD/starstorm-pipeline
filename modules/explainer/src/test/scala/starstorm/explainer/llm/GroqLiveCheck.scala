package starstorm.explainer.llm

import starstorm.common.config.StarStormConfig

/** Calls the real Groq API with a few sample repos, to choose a model (ERD §10). Needs `GROQ_API_KEY` in `.env`.
  * {{{
  *   sbt "explainer/Test/runMain starstorm.explainer.llm.GroqLiveCheck openai/gpt-oss-20b qwen/qwen3.8-27b"
  * }}}
  */
object GroqLiveCheck {

  val Samples = Seq(
    RepoText("microsoft/typescript-go", Some("# TypeScript 7\nStaging repo for development of native port of TypeScript. The compiler and language service rewritten in Go, about 10x faster."), Some("Staging repo for development of native port of TypeScript"), Nil),
    RepoText("mrthomasmoder/Fortnite-Cheat-Ethify", Some("# Fortnite Cheat\nUndetected aimbot, ESP and spoofer. Download the loader from the link and disable your antivirus."), None, Seq("fortnite", "cheat")),
    RepoText("modelcontextprotocol/servers", Some("# Model Context Protocol servers\nReference implementations of MCP servers that give LLMs access to tools and data sources."), Some("Model Context Protocol Servers"), Seq("mcp")),
    RepoText("codecrafters-io/build-your-own-x", Some("# Build your own <insert-technology-here>\nMaster programming by recreating your favorite technologies from scratch."), None, Nil)
  )

  def main(args: Array[String]): Unit = {
    val key = StarStormConfig.load().llm.apiKey.getOrElse(sys.error("GROQ_API_KEY is not set in .env"))
    for (model <- args) {
      val client = new GroqClient(key, model)
      try {
        println(s"\n== $model")
        Samples.foreach { t =>
          val start  = System.nanoTime()
          val result = client.explain(t)
          println(s"  ${t.repo.padTo(40, ' ')} ${(System.nanoTime() - start) / 1000000} ms  $result")
          Thread.sleep(2500)
        }
      } finally client.close()
    }
  }
}
