package starstorm.enricher.github

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant, ZoneOffset}

import scala.collection.JavaConverters._

import com.sun.net.httpserver.{HttpExchange, HttpServer}

/** A local HTTP server standing in for api.github.com, on `port` (0: any free port). Each path has a queue of
  * answers (the last one repeats), and every request is recorded with the headers the client sent.
  */
final class FakeGitHub(port: Int = 0) extends AutoCloseable {
  import FakeGitHub._

  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0)
  private var answers  = Map.empty[String, Vector[Answer]]
  @volatile var requests: Vector[Request] = Vector.empty

  server.createContext(
    "/",
    (ex: HttpExchange) => {
      val path = ex.getRequestURI.getRawPath
      val headers = ex.getRequestHeaders.asScala.map { case (k, v) => k.toLowerCase -> v.asScala.mkString(",") }.toMap
      synchronized { requests :+= Request(path, headers) }
      val answer = synchronized {
        answers.get(path) match {
          case Some(Vector(only)) => only
          case Some(next +: rest) => answers += path -> rest; next
          case _                  => Answer(404, """{"message":"Not Found"}""")
        }
      }
      answer.headers.foreach { case (k, v) => ex.getResponseHeaders.add(k, v) }
      val bytes = answer.body.getBytes(StandardCharsets.UTF_8)
      ex.sendResponseHeaders(answer.status, if (bytes.isEmpty) -1 else bytes.length.toLong)
      if (bytes.nonEmpty) ex.getResponseBody.write(bytes)
      ex.close()
    }
  )
  server.start()

  val url: String = s"http://127.0.0.1:${server.getAddress.getPort}"

  /** Answers for `path` in order; the last one is repeated. */
  def on(path: String, first: Answer, more: Answer*): Unit = synchronized { answers += path -> (first +: more.toVector) }

  def paths: Vector[String] = requests.map(_.path)

  override def close(): Unit = server.stop(0)
}

object FakeGitHub {
  final case class Answer(status: Int, body: String = "", headers: Map[String, String] = Map.empty)
  final case class Request(path: String, headers: Map[String, String]) {
    def token: Option[String] = headers.get("authorization").map(_.stripPrefix("Bearer "))
  }

  def repoJson(description: Option[String], topics: Seq[String]): String = {
    val d = description.fold("null")(s => "\"" + s + "\"")
    s"""{"full_name":"x","description":$d,"topics":[${topics.map("\"" + _ + "\"").mkString(",")}]}"""
  }

  def limit(remaining: Int, reset: Instant): Map[String, String] =
    Map("x-ratelimit-remaining" -> remaining.toString, "x-ratelimit-reset" -> reset.getEpochSecond.toString)
}

/** A clock that moves only when told to. The tests' sleeper moves it instead of sleeping. */
final class FakeClock(var now: Instant) extends Clock {
  var slept: Vector[Duration] = Vector.empty

  def sleep(d: Duration): Unit = { slept :+= d; now = now.plus(d) }

  override def instant(): Instant                    = now
  override def getZone: java.time.ZoneId              = ZoneOffset.UTC
  override def withZone(zone: java.time.ZoneId): Clock = this
}
