package starstorm.producer

import java.time.Instant

import starstorm.common.kafka.Json
import starstorm.common.model.{EventType, GhEvent, RefType}

/** Lines are real events from hour 2025-03-12-15, with user logins and their repos replaced (as in contracts.md). */
class TrimSpec extends munit.FunSuite {

  private val watch =
    """{"id":"47482977596","type":"WatchEvent","actor":{"id":1,"login":"some-user","display_login":"some-user","gravatar_id":"","url":"https://api.github.com/users/some-user","avatar_url":"https://avatars.githubusercontent.com/u/1?"},"repo":{"id":676934005,"name":"YaLTeR/niri","url":"https://api.github.com/repos/YaLTeR/niri"},"payload":{"action":"started"},"public":true,"created_at":"2025-03-12T15:02:38Z"}"""

  private val newRepo =
    """{"id":"47482950465","type":"CreateEvent","actor":{"id":1,"login":"some-user","display_login":"some-user","gravatar_id":"","url":"https://api.github.com/users/some-user","avatar_url":"https://avatars.githubusercontent.com/u/1?"},"repo":{"id":947357008,"name":"some-user/coler","url":"https://api.github.com/repos/some-user/coler"},"payload":{"ref":null,"ref_type":"repository","master_branch":"main","description":"coler","pusher_type":"user"},"public":true,"created_at":"2025-03-12T15:02:05Z"}"""

  private val newBranch =
    """{"id":"47483005560","type":"CreateEvent","actor":{"id":2,"login":"other-user","display_login":"other-user","gravatar_id":"","url":"https://api.github.com/users/other-user","avatar_url":"https://avatars.githubusercontent.com/u/2?"},"repo":{"id":947357171,"name":"other-user/tst","url":"https://api.github.com/repos/other-user/tst"},"payload":{"ref":"main","ref_type":"branch","master_branch":"main","description":null,"pusher_type":"user"},"public":true,"created_at":"2025-03-12T15:03:13Z"}"""

  private val push =
    """{"id":"47482875891","type":"PushEvent","actor":{"id":3,"login":"third-user","display_login":"third-user","gravatar_id":"","url":"https://api.github.com/users/third-user","avatar_url":"https://avatars.githubusercontent.com/u/3?"},"repo":{"id":869167915,"name":"some-org/some-repo","url":"https://api.github.com/repos/some-org/some-repo"},"payload":{"repository_id":869167915,"push_id":23131224577,"size":0,"distinct_size":0,"ref":"refs/heads/main","head":"8d2f8c51c347d2909f5d961f7ff176e92eac3c85","before":"99b859c9fa97f78b01ebbf4f42a3079ac0991b6d","commits":[]},"public":true,"created_at":"2025-03-12T15:00:36Z"}"""

  test("a WatchEvent keeps the five base fields only") {
    assertEquals(
      Trim.parse(watch),
      Right(GhEvent("47482977596", EventType.Watch, "YaLTeR/niri", "some-user", Instant.parse("2025-03-12T15:02:38Z")))
    )
  }

  test("a new repo (CreateEvent, ref_type repository) keeps refType and description") {
    val event = Trim.parse(newRepo).toOption.get
    assertEquals(event.eventType, EventType.Create)
    assertEquals(event.refType, Some(RefType.Repository))
    assertEquals(event.description, Some("coler"))
  }

  test("a new branch with a null description keeps refType, description is None") {
    val event = Trim.parse(newBranch).toOption.get
    assertEquals(event.refType, Some(RefType.Branch))
    assertEquals(event.description, None)
  }

  test("other event types never get refType or description") {
    val event = Trim.parse(push).toOption.get
    assertEquals(event.eventType, EventType.Push)
    assertEquals(event.repo, "some-org/some-repo")
    assertEquals(event.refType, None)
    assertEquals(event.description, None)
  }

  test("the trimmed event is written as the contract JSON") {
    assertEquals(
      Json.write(Trim.parse(newRepo).toOption.get),
      """{"id":"47482950465","eventType":"CreateEvent","repo":"some-user/coler","actor":"some-user","createdAt":"2025-03-12T15:02:05Z","refType":"repository","description":"coler"}"""
    )
    assertEquals(
      Json.write(Trim.parse(watch).toOption.get),
      """{"id":"47482977596","eventType":"WatchEvent","repo":"YaLTeR/niri","actor":"some-user","createdAt":"2025-03-12T15:02:38Z"}"""
    )
  }

  test("a line that is not JSON is a Left") {
    assert(Trim.parse("""{"id":"1","type":""").isLeft)
  }

  test("a missing repo.name is a Left that says which field") {
    val line   = watch.replace(""""name":"YaLTeR/niri",""", "")
    val result = Trim.parse(line)
    assert(result.isLeft)
    assert(result.left.get.contains("name"), result.left.get)
  }
}
