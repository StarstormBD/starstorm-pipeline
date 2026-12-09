package starstorm.producer.source

import java.io.IOException
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Path, StandardCopyOption}
import java.time.Duration

/** The answer to "is this GH Archive hour there yet?" */
sealed trait Fetch

object Fetch {

  /** The file is now complete at the target path. */
  case object Downloaded extends Fetch

  /** Not on GH Archive (HTTP 404): it is published a few minutes after its hour ends, or never. */
  case object NotPublished extends Fetch

  /** Any other problem (network, server error, download cut off). Worth trying again later. */
  final case class Failed(reason: String) extends Fetch
}

/** Downloads one GH Archive hour file. A trait so tests can publish files on a fake clock. */
trait HourDownloader {

  /** Downloads the hour `label` (e.g. "2026-12-09-15") to `target`. The file appears at `target` only
    * once it is complete, so a file found there is never half written.
    */
  def fetch(label: String, target: Path): Fetch
}

/** Downloads from data.gharchive.org with the JDK's own HTTP client (no extra library). One request per
  * call; retrying is up to the caller ([[GhArchiveLiveSource]] tries again every minute).
  *
  * @param baseUrl        where the hour files are; a local server in tests
  * @param requestTimeout the longest one download may take (a 2026 hour is 3–5 MB)
  */
final class HttpHourDownloader(
    baseUrl: String = HttpHourDownloader.GhArchiveUrl,
    requestTimeout: Duration = Duration.ofMinutes(2)
) extends HourDownloader {

  private val client = HttpClient
    .newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()

  override def fetch(label: String, target: Path): Fetch = {
    val url = s"${baseUrl.stripSuffix("/")}/${HourFile.fileName(label)}"
    // The body goes to a temporary file of our own next to the target, then is moved into place in one
    // step. Its name starts with "." and is not the `.part` of scripts/download-data.sh, which may be
    // filling the same folder at the same time.
    val temp = Files.createTempFile(target.toAbsolutePath.getParent, s".$label.", HttpHourDownloader.TempSuffix)
    try {
      val request = HttpRequest
        .newBuilder(URI.create(url))
        .timeout(requestTimeout)
        .header("User-Agent", "starstorm-producer")
        .GET()
        .build()
      // If the connection drops before Content-Length bytes have arrived, `send` throws an IOException.
      val response = client.send(request, HttpResponse.BodyHandlers.ofFile(temp))
      response.statusCode() match {
        case 200 =>
          Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
          Fetch.Downloaded
        case 404  => Fetch.NotPublished
        case code => Fetch.Failed(s"HTTP $code from $url")
      }
    } catch {
      case e: IOException => Fetch.Failed(s"${e.getClass.getSimpleName}: ${e.getMessage} ($url)")
    } finally Files.deleteIfExists(temp)
  }
}

object HttpHourDownloader {

  /** GH Archive's hour files: https://data.gharchive.org/2026-12-09-15.json.gz */
  val GhArchiveUrl = "https://data.gharchive.org"

  /** Ending of the temporary files, so ones left by a killed producer can be found and removed. */
  val TempSuffix = ".download"
}
