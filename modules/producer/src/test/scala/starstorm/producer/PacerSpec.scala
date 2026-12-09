package starstorm.producer

import java.time.{Duration, Instant}

import starstorm.producer.source.Pacer

class PacerSpec extends munit.FunSuite {

  private val midnight = Instant.parse("2025-03-12T00:00:00Z")
  private val oneHour  = midnight.plusSeconds(3600)

  test("one GitHub hour takes 60 / S minutes (US8)") {
    assertEquals(Pacer.wallOffset(midnight, oneHour, 1), Duration.ofMinutes(60))
    assertEquals(Pacer.wallOffset(midnight, oneHour, 10), Duration.ofMinutes(6))
    assertEquals(Pacer.wallOffset(midnight, oneHour, 50), Duration.ofSeconds(72))
  }

  test("an event at the start is due at once") {
    assertEquals(Pacer.wallOffset(midnight, midnight, 50), Duration.ZERO)
  }

  test("an event later in the day: 15:30 at 50x is due after 18.6 minutes") {
    assertEquals(Pacer.wallOffset(midnight, Instant.parse("2025-03-12T15:30:00Z"), 50), Duration.ofSeconds(1116))
  }

  test("waitFor sleeps until the event is due, and not again for the same time") {
    val clock = new FakeClock
    val pacer = new Pacer(midnight, 50, clock)
    assertEquals(pacer.waitFor(midnight.plusSeconds(50)), 0L) // due 1 s after start
    assertEquals(clock.nanos, 1000000000L)
    assertEquals(pacer.waitFor(midnight.plusSeconds(50)), 0L)
    assertEquals(clock.nanos, 1000000000L)
  }

  test("when behind, waitFor does not sleep and reports how late it is") {
    val clock = new FakeClock
    val pacer = new Pacer(midnight, 50, clock)
    clock.advanceSeconds(6) // e.g. a slow send
    assertEquals(pacer.waitFor(midnight.plusSeconds(100)), 4000000000L) // was due at 2 s
    assertEquals(clock.nanos, 6000000000L)
  }

  test("speed must be at least 1") {
    intercept[IllegalArgumentException](new Pacer(midnight, 0, new FakeClock))
  }
}
