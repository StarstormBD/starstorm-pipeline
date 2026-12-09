package starstorm.producer

import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}

import scala.collection.JavaConverters._

import com.sun.net.httpserver.{HttpExchange, HttpServer}

import starstorm.producer.source.{Fetch, HttpHourDownloader}

/** The real HTTP downloader against a local stand-in for data.gharchive.org. */
class HttpHourDownloaderSpec extends munit.FunSuite {

  private val hourBytes: Array[Byte] = {
    val tmp = Files.createTempFile("hour", ".json.gz")
    try Files.readAllBytes(TestFiles.writeGz(tmp, Seq(TestFiles.rawEvent("1", Instant.parse("2026-12-09T15:00:10Z")))))
    finally Files.delete(tmp)
  }

  /** A local server (its URL) and an empty folder: hour 15 is published, 16 is not yet (404), 17 gives a
    * server error, 18 is cut off.
    */
  private final case class Env(url: String, dir: Path, server: HttpServer)

  private val gharchive = FunFixture[Env](
    setup = _ => {
      val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      server.createContext(
        "/",
        (exchange: HttpExchange) => {
          exchange.getRequestURI.getPath match {
            case "/2026-12-09-15.json.gz" =>
              exchange.sendResponseHeaders(200, hourBytes.length.toLong)
              exchange.getResponseBody.write(hourBytes)
            case "/2026-12-09-17.json.gz" =>
              exchange.sendResponseHeaders(500, -1)
            case "/2026-12-09-18.json.gz" =>
              // Promise the whole file, send half, then drop the connection.
              exchange.sendResponseHeaders(200, hourBytes.length.toLong)
              exchange.getResponseBody.write(hourBytes, 0, hourBytes.length / 2)
              exchange.getResponseBody.flush()
            case _ =>
              exchange.sendResponseHeaders(404, -1)
          }
          exchange.close()
        }
      )
      server.start()
      Env(s"http://127.0.0.1:${server.getAddress.getPort}", Files.createTempDirectory("download"), server)
    },
    teardown = env => {
      env.server.stop(0)
      Files.walk(env.dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
    }
  )

  private def filesIn(dir: Path): List[String] = Files.list(dir).iterator().asScala.map(_.getFileName.toString).toList.sorted

  gharchive.test("a published hour is downloaded whole, with no temporary file left") { env =>
    val target = env.dir.resolve("2026-12-09-15.json.gz")
    assertEquals(new HttpHourDownloader(env.url).fetch("2026-12-09-15", target), Fetch.Downloaded)
    assertEquals(Files.readAllBytes(target).toList, hourBytes.toList)
    assertEquals(filesIn(env.dir), List("2026-12-09-15.json.gz"))
  }

  gharchive.test("an hour not published yet (404) leaves nothing behind") { env =>
    val result = new HttpHourDownloader(env.url).fetch("2026-12-09-16", env.dir.resolve("2026-12-09-16.json.gz"))
    assertEquals(result, Fetch.NotPublished)
    assertEquals(filesIn(env.dir), Nil)
  }

  gharchive.test("a server error or a cut-off download is a failure to retry, and leaves nothing behind") { env =>
    val (url, dir)  = (env.url, env.dir)
    val downloader = new HttpHourDownloader(url, requestTimeout = Duration.ofSeconds(10))
    downloader.fetch("2026-12-09-17", dir.resolve("2026-12-09-17.json.gz")) match {
      case Fetch.Failed(reason) => assert(reason.contains("HTTP 500"), reason)
      case other                => fail(s"expected a failure, got $other")
    }
    assert(downloader.fetch("2026-12-09-18", dir.resolve("2026-12-09-18.json.gz")).isInstanceOf[Fetch.Failed])
    assertEquals(filesIn(dir), Nil)
  }

  gharchive.test("nothing listens there: a failure, not an exception") { env =>
    val result = new HttpHourDownloader("http://127.0.0.1:1").fetch("2026-12-09-15", env.dir.resolve("x.json.gz"))
    assert(result.isInstanceOf[Fetch.Failed], result.toString)
  }
}
