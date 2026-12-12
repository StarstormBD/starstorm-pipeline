package starstorm.enricher.similar

import java.nio.file.Paths
import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.MongoClients

import starstorm.common.config.StarStormConfig
import starstorm.enricher.embed.MiniLmEmbedder
import starstorm.enricher.lsh.LshConfigStore

/** Command-line search over the searchable repos (F12, US6), reading MongoDB only: `repos` and the stored
  * `lsh_config` (never created or changed here).
  *
  * {{{
  *   sbt "enricher/runMain starstorm.enricher.similar.SearchMain search vector database in rust"
  *   sbt "enricher/runMain starstorm.enricher.similar.SearchMain similar microsoft/typescript-go"
  * }}}
  *
  * Prints up to 10 results with their exact cosine score and "README" or "description only", or a message
  * when there are none. `search` loads the embedding model (`starstorm.embed.modelDir`); `similar` doesn't
  * need it. Exit code 0 when the lookup ran (with or without results), 2 for wrong arguments, 1 on an error
  * (MongoDB down, no `lsh_config` yet, model missing).
  */
object SearchMain {

  /** What to look up. */
  sealed trait Command
  final case class Search(query: String)  extends Command
  final case class Similar(repo: String)  extends Command

  val Usage: String =
    """Usage:
      |  SearchMain search <free text ...>    repos matching the text, e.g. search vector database in rust
      |  SearchMain similar <owner/name>      repos similar to that repo""".stripMargin

  /** The command, or a message explaining what is wrong with the arguments. */
  def parse(args: Seq[String]): Either[String, Command] =
    args.toList match {
      case "search" :: rest =>
        val query = rest.mkString(" ").trim
        if (query.isEmpty) Left("search needs a query text") else Right(Search(query))
      case "similar" :: repo :: Nil =>
        if (isRepoName(repo)) Right(Similar(repo)) else Left(s"'$repo' is not a repo name of the form owner/name")
      case "similar" :: Nil  => Left("similar needs a repo name (owner/name)")
      case "similar" :: _    => Left("similar takes exactly one repo name (owner/name)")
      case Nil               => Left("no command given")
      case other :: _        => Left(s"unknown command '$other'; expected search or similar")
    }

  /** `owner/name`: two non-empty parts without spaces. */
  def isRepoName(s: String): Boolean = {
    val parts = s.split("/", -1)
    parts.length == 2 && parts.forall(p => p.nonEmpty && !p.exists(_.isWhitespace))
  }

  /** The lines printed for a free-text search. */
  def formatSearch(query: String, results: Seq[SimilarRepo]): String =
    if (results.isEmpty) s"""No searchable repo is similar to "$query"."""
    else s"""Top ${results.size} for "$query":\n""" + table(results)

  /** The lines printed for a similar-repos lookup. */
  def formatSimilar(repo: String, lookup: SimilarLookup): String = lookup match {
    case SimilarLookup.UnknownRepo   => s"$repo is not in repos."
    case SimilarLookup.NotSearchable => s"$repo has no embedding yet (no README and no description stored), so it can't be compared."
    case SimilarLookup.Found(Seq())  => s"No searchable repo is similar to $repo."
    case SimilarLookup.Found(rs)     => s"Top ${rs.size} similar to $repo:\n" + table(rs)
  }

  /** One line per result: rank, repo, score with 4 decimals, label. */
  def table(results: Seq[SimilarRepo]): String =
    if (results.isEmpty) ""
    else {
      val line = s"%2d. %-${results.map(_.repo.length).max}s  %.4f  %s"
      results.zipWithIndex
        .map { case (r, i) => line.formatLocal(Locale.ROOT, i + 1, r.repo, r.score, r.label) }
        .mkString("\n")
    }

  /** The line printed when a lookup fails: the exception's message, or its class name when it has none. */
  def failureMessage(e: Throwable): String =
    "Search failed: " + Option(e.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(e.getClass.getName)

  def main(args: Array[String]): Unit = {
    val code = parse(args.toSeq) match {
      case Left(problem) =>
        System.err.println(s"$problem\n$Usage")
        2
      case Right(command) =>
        try { println(run(command)); 0 }
        catch {
          case NonFatal(e) =>
            System.err.println(failureMessage(e))
            1
        }
    }
    sys.exit(code)
  }

  /** Runs `command` against the configured MongoDB and returns what to print. */
  def run(command: Command): String = {
    val config = StarStormConfig.load()
    val mongo = MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(config.mongo.uri))
        .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
        .build()
    )
    try {
      val database = mongo.getDatabase(config.mongo.database)
      val similar  = new SimilarRepos(new LshConfigStore(database).load(), new MongoCandidateSource(database))
      command match {
        case Similar(repo) => formatSimilar(repo, similar.similarTo(repo))
        case Search(query) =>
          val embedder = MiniLmEmbedder.load(Paths.get(config.embed.modelDir))
          try formatSearch(query, similar.search(query, embedder))
          finally embedder.close()
      }
    } finally mongo.close()
  }
}
