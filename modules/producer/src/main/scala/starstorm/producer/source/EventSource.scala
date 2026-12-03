package starstorm.producer.source

import starstorm.common.model.GhEvent

/** Where the producer gets its events from (ERD §6.4). `ProducerMain` picks the implementation from
  * `starstorm.source` and passes it in; the rest of the producer only knows this trait, so switching
  * replay ↔ live is one setting (constitution II, SC-007).
  *
  *  - [[ReplaySource]]: one day of GH Archive files from `data/`, at speed 1x–50x (F1, STA-7)
  *  - `GhArchiveLiveSource`: each new GH Archive hour as it is published (F13, STA-12, not built yet)
  */
// A trait is Scala's version of an interface: it says what a source can do, not how.
trait EventSource {

  /** Sends every event to `sink`, in event-time order, at the source's own pace.
    * Returns when there are no more events (the replay is finished). Throws on a problem it can't fix.
    */
  def run(sink: EventSink): Unit
}

/** Where a source sends its events. In the producer: Kafka plus the `status` document
  * ([[starstorm.producer.ProducerSink]]). In tests: a list in memory.
  *
  * Splitting "where events come from" (source) from "where they go" (sink) means the source code has
  * no Kafka or MongoDB in it, so it can be tested on its own.
  */
trait EventSink {

  /** One trimmed event. Called in event-time order. */
  def send(event: GhEvent): Unit

  /** Every event of this GH Archive hour has been passed to `send`. `file` is the hour's name,
    * e.g. "2025-03-12-15" (stored as `status.lastFile`).
    */
  def fileDone(file: String): Unit
}
