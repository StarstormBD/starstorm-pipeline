# Contracts: Kafka messages and MongoDB documents

**Status:** merged 2 Dec 2026 (STA-5). From now on, shapes change only as described in [Changing a contract](#changing-a-contract).

This file says exactly what goes into every Kafka topic and every MongoDB collection, so each of us can build and test our part against fake data without waiting for the others. The same shapes exist as Scala case classes in `modules/common` (package `starstorm.common`). If this file and the code disagree, fix one of them in the same pull request.

| What | Where in code |
|---|---|
| Kafka messages, MongoDB documents, allowed values | `common/model/` |
| Topic names and partitions | `common/kafka/Topics.scala` |
| JSON for Kafka messages (JVM services), `to_json` options (Spark) | `common/kafka/Json.scala` |
| Collection names and `_id` builders | `common/mongo/Collections.scala` (`Collections`, `Ids`) |
| Config shape | `common/config/StarStormConfig.scala` |
| "Already enriched?" interface | `common/enrich/EnrichedRepos.scala` |
| LSH band keys from the `lsh_config` hyperplanes | `common/lsh/LshIndex.scala` |

## Three similar names

| Name | What it is |
|---|---|
| `RepoWindow` | Scala case class: one repo's counts in one 5-minute window |
| `repo-windows` (hyphen) | **Kafka topic**. Q1 publishes each final row; Q2 streams it to decide on alerts |
| `repo_windows` (underscore) | **MongoDB collection**. Q1 stores the same rows as history (insights, repo page) |

Same data, two jobs: the topic is for streaming, the collection is for storage.

## Conventions

1. **Field names are camelCase** and identical in Scala, Kafka JSON and MongoDB. Spark reads and writes the case classes directly, no renaming.
2. **Times** are `java.time.Instant` in UTC. In Kafka JSON they are ISO-8601 strings (`"2025-03-12T15:05:00Z"`); in MongoDB they are BSON dates. Every window uses the event's own time (`createdAt`), never arrival time.
3. **Spark sessions run in UTC:** `spark.sql.session.timeZone=UTC`.
4. **Allowed values** (statuses, reasons, rule names…) are lowercase strings with constants in the code, e.g. `EnrichStatus.NotFound == "not_found"`. Use the constants, not string literals.
5. **Types** are limited to what Spark can encode: `String`, `Int`, `Long`, `Double`, `Boolean`, `Instant`, `Option`, `Seq`, `Map[String, _]`, and nested case classes. No sealed traits or `Enumeration`.
6. **Optional fields** (`Option`) are left out of the JSON when empty. Spark's `to_json` does the same.
7. **Writing and reading JSON** gives the same text on both sides (checked in STA-6):
   - JVM services (producer, enricher, explainer): `Json.write(message)` and `Json.read[T](text)`
   - Spark jobs: `from_json(col("value"), Encoders.product[T].schema)` to read; `to_json(struct(...), Json.SparkOptions)` to write. Without `Json.SparkOptions`, Spark writes times as `…:00.000Z`. Everyone can still read that, but it isn't the agreed form.
8. **Kafka key = repo name** (`"owner/name"`) on every topic, so all messages about one repo stay in order.
9. **`_id` is deterministic**, built with `Ids`. Writing the same result twice (e.g. after a restart replays a micro-batch) replaces the document instead of duplicating it (N3).
10. **One writer per field.** `repos` and `alerts` have two writers each. Each writer has its own case class and updates only its own fields (`$set` with upsert; Spark connector `operationType=update`), so neither overwrites the other.

The JSON examples below are made up unless they say they come from real events.

## Kafka topics

Single broker, replication factor 1.

| Topic | Partitions | Value | Written by | Read by |
|---|---|---|---|---|
| `github-events` | 6 | `GhEvent` | producer | Q1, Q2 (star-farm check), Q3 |
| `repo-windows` | 6 | `RepoWindow` | Q1 | Q2 |
| `repos-to-enrich` | 3 | `RepoToEnrich` | Q1, Q2, Q3 | enricher |
| `trend-alerts` | 3 | `AlertChange` | Q2 | LLM explainer |

### `github-events`: `GhEvent`

One public GitHub event, trimmed by the producer.

| Field | Type | From GH Archive | Notes |
|---|---|---|---|
| `id` | String | `id` | used to drop duplicates |
| `eventType` | String | `type` | e.g. `WatchEvent` (a star), `ForkEvent`, `CreateEvent`, `PushEvent` |
| `repo` | String | `repo.name` | `"owner/name"`; also the Kafka key |
| `actor` | String | `actor.login` | bots end in `[bot]`; use `GhEvent.isBot` |
| `createdAt` | Instant | `created_at` | original event time |
| `refType` | Option[String] | `payload.ref_type` | CreateEvent only: `repository`, `branch` or `tag` |
| `description` | Option[String] | `payload.description` | CreateEvent only, when not null |

A new repo is `eventType == "CreateEvent" && refType == Some("repository")`. `refType` is needed because GH Archive repeats the repo description on branch and tag creations too. In our sample hour, 11,768 of the 14,524 CreateEvents with a description were branches or tags.

```json
{"id":"47482844853","eventType":"WatchEvent","repo":"ZgzInfinity/OutRun","actor":"some-user","createdAt":"2025-03-12T15:00:00Z"}
{"id":"47482845076","eventType":"CreateEvent","repo":"some-user/web","actor":"some-user","createdAt":"2025-03-12T15:00:00Z","refType":"repository","description":"this is my new website"}
```

(Both taken from real events in hour 2025-03-12-15, with the user's login replaced.)

**Facts from hour 2025-03-12-15**, to size your part:

| Measure | Count |
|---|---|
| Events | 283,110 |
| Bot events | 57,334 (20%) |
| WatchEvents (stars) | 11,669 |
| ForkEvents | 2,597 |
| New repos | 10,199, of which 2,756 have a description |
| Duplicate ids within the hour | 0 |

Lines in the file are not strictly in time order: 1,766 lines are earlier than the line before them. The producer sorts each hour before publishing.

### `repo-windows`: `RepoWindow`

One repo's counts in one 5-minute window. Q1 emits each (repo, window) **once, when final** (append mode, after the watermark passes the window's end), and **only when `attention` > 0**. That keeps it to repos with stars or forks: roughly 1–2k rows per window instead of about 25k.

| Field | Type | Notes |
|---|---|---|
| `repo` | String | |
| `windowStart` | Instant | inclusive |
| `windowEnd` | Instant | exclusive, start + 5 min |
| `eventsByType` | Map[String, Long] | non-bot, de-duplicated events per `eventType` |
| `stars` | Long | distinct non-bot users who starred |
| `forks` | Long | distinct non-bot users who forked |
| `attention` | Long | `Attention.score(stars, forks)` = stars + 2 × forks |

```json
{"repo":"microsoft/typescript-go","windowStart":"2025-03-12T15:05:00Z","windowEnd":"2025-03-12T15:10:00Z","eventsByType":{"WatchEvent":120,"ForkEvent":9,"IssuesEvent":2},"stars":118,"forks":9,"attention":136}
```

### `repos-to-enrich`: `RepoToEnrich`

A request to enrich one repo. The same repo can be requested many times; the enricher fetches it once.

| Field | Type | Notes |
|---|---|---|
| `repo` | String | |
| `reason` | String | `attention` (Q3: ≥ 10 over the last hour), `alert` (Q2), `description_only` (Q1: new repo with a description) |
| `description` | Option[String] | only with `description_only`: the CreateEvent's description, embedded with no GitHub call |
| `at` | Instant | event time that triggered it (window end, or the CreateEvent's `createdAt`) |

```json
{"repo":"some-user/web","reason":"description_only","description":"this is my new website","at":"2025-03-12T15:00:00Z"}
{"repo":"microsoft/typescript-go","reason":"alert","at":"2025-03-12T15:10:00Z"}
```

### `trend-alerts`: `AlertChange`

Sent by Q2 every time it opens, updates or closes an alert, carrying the alert's state after the change. The explainer doesn't need to read `alerts` first.

| Field | Type | Notes |
|---|---|---|
| `alertId` | String | `_id` in `alerts` |
| `repo` | String | |
| `change` | String | `opened`, `updated`, `closed` |
| `status` | String | `active`, `closed` |
| `start` | Instant | start of the first spiking window |
| `end` | Option[Instant] | end of the last spiking window; only once closed |
| `windowEnd` | Instant | end of the window that caused this change |
| `latestScore` | Long | attention of the latest spiking window |
| `peakScore` | Long | highest attention in the episode so far |
| `baseline` | Option[Double] | the repo's mean attention per 5 min; empty under the fixed rule or with no baseline |
| `rule` | String | `baseline` or `fixed` |
| `suspicious` | Boolean | > 50% of the episode's stars so far are from star-farm accounts |

```json
{"alertId":"microsoft/typescript-go|2025-03-12T15:05:00Z","repo":"microsoft/typescript-go","change":"opened","status":"active","start":"2025-03-12T15:05:00Z","windowEnd":"2025-03-12T15:10:00Z","latestScore":136,"peakScore":136,"baseline":0.4,"rule":"baseline","suspicious":false}
```

## MongoDB collections

| Collection | One document per | `_id` | Case class | Written by |
|---|---|---|---|---|
| `windows` | 5-min window | `"2025-03-12T15:05:00Z"` | `WindowDoc` | Q1 |
| `repo_windows` | repo × window, attention > 0 | `"owner/name\|2025-03-12T15:05:00Z"` | `RepoWindowDoc` | Q1 |
| `repos` | repo | `"owner/name"` | `RepoActivity` + `RepoEnrichment` | Q1, enricher |
| `alerts` | spike episode | `"owner/name\|<start>"` | `AlertDoc` + `AlertExplanation` | Q2, LLM explainer |
| `baselines` | repo with attention in the 2 baseline days | `"owner/name"` | `BaselineDoc` | baselines batch |
| `eval_runs` | structure × parameter setting | `"bloom\|2025-03-12\|fpp=0.01,n=50000.0"` | `EvalRunDoc` | accuracy tool |
| `lsh_config` | (one document) | `"lsh"` | `LshConfigDoc` | enricher, once |
| `insights` | insight query × time range | `"peak_hours\|<from>\|<to>"` | `InsightDoc[Row]` | insights batch |
| `status` | (one document) | `"producer"` | `StatusDoc` | producer |

To build these strings in Spark SQL, use `date_format(col, Ids.SparkTimeFormat)` with the session in UTC.

### `windows` (Q1)

| Field | Type | Notes |
|---|---|---|
| `windowStart`, `windowEnd` | Instant | |
| `totalEvents` | Long | non-bot, de-duplicated |
| `eventsByType` | Map[String, Long] | |
| `distinctUsersApprox` | Long | HyperLogLog++ over all repos |
| `distinctUsersExact` | Long | exact, for the accuracy comparison |
| `top10Approx` | Seq[{repo, attention}] | Count-Min Sketch + top-k heap; `attention` is the CMS estimate |
| `top10Exact` | Seq[{repo, attention}] | exact |

### `repo_windows` (Q1)

The fields of `RepoWindow` plus `_id`. Build it with `RepoWindowDoc.from(repoWindow)`.

### `repos` (Q1 and the enricher)

| Field | Type | Writer | Notes |
|---|---|---|---|
| `firstSeen` | Instant | Q1 | earliest `windowStart` of the repo's `repo_windows` |
| `lastSeen` | Instant | Q1 | latest `windowEnd` |
| `totalStars`, `totalForks` | Long | Q1 | sums over the repo's windows |
| `peakAttention` | Long | Q1 | highest attention in one window |
| `enrichStatus` | String | enricher | `pending`, `fetched`, `not_found` |
| `enrichedAt` | Option[Instant] | enricher | when GitHub was called |
| `readme` | Option[String] | enricher | |
| `description` | Option[String] | enricher | from GitHub, or from the CreateEvent |
| `topics` | Seq[String] | enricher | |
| `embedding` | Option[Seq[Double]] | enricher | 384 numbers, all-MiniLM-L6-v2 |
| `textSource` | Option[String] | enricher | `readme` or `description` |
| `lshBands` | Seq[String] | enricher | 16 band keys, **indexed**; see `lsh_config` |

A repo can have only Q1 fields (seen, never enriched) or only enricher fields (a description-only new repo with no stars yet).

### `alerts` (Q2 and the LLM explainer)

| Field | Type | Writer | Notes |
|---|---|---|---|
| `repo`, `status`, `start`, `end`, `latestScore`, `peakScore`, `baseline`, `rule`, `suspicious` | | Q2 | same as `AlertChange` |
| `durationMinutes` | Long | Q2 | `end` (or the latest spiking window's end while active) − `start` |
| `starFarmShare` | Double | Q2 | 0 to 1; `suspicious` = share > 0.5 |
| `updatedAt` | Instant | Q2 | end of the window that last changed the alert |
| `category` | String | explainer | `ai_agent`, `mcp_server_or_claude_skill`, `dev_tool`, `security`, `learning_resource`, `other` |
| `reason` | String | explainer | one sentence |
| `explainedAt` | Instant | explainer | |

`category`, `reason` and `explainedAt` are missing until the LLM answers. A failed call never blocks the alert.

### `baselines` (baselines batch)

| Field | Type | Notes |
|---|---|---|
| `meanAttention` | Double | mean attention per 5-min window, **over all windows of the 2 days, zeros included** |
| `stddevAttention` | Double | over the same windows |
| `windows` | Long | windows averaged over: 576 for 2 full days |
| `days` | Seq[String] | e.g. `["2025-03-10", "2025-03-11"]` |
| `computedAt` | Instant | |

A repo with no document here has no baseline (the "≥ 10 with no baseline" case).

### `eval_runs` (accuracy tool)

| Field | Type | Notes |
|---|---|---|
| `structure` | String | `hll`, `cms_top10`, `cms_star_farm`, `bloom`, `lsh` |
| `params` | Map[String, Double] | e.g. `{"epsilon": 0.001, "delta": 0.01}` |
| `metric` | String | `relative_error`, `top10_overlap`, `count_error`, `false_positive_rate`, `recall_at_10` |
| `error` | Double | main value (the mean, when there is one value per window) |
| `extraMetrics` | Map[String, Double] | e.g. `{"p95": 0.031}` |
| `approx`, `exact` | {memoryBytes: Long, timeMs: Long} | |
| `dataset` | String | e.g. `"2025-03-12"` |
| `runAt` | Instant | |

Re-running the same structure and setting on the same dataset replaces its document.

### `lsh_config` (enricher, once)

| Field | Type | Notes |
|---|---|---|
| `seed` | Long | |
| `dim` | Int | 384 |
| `bands` | Int | 16 |
| `rowsPerBand` | Int | 8 (16 × 8 = 128 hyperplanes) |
| `hyperplanes` | Seq[Seq[Double]] | 128 vectors of 384 numbers |
| `createdAt` | Instant | |

**Band keys** (stored in `repos.lshBands`). The Scala enricher and the future Python API must produce exactly the same keys:
- Band `b` (0 to 15) uses hyperplanes `8b` to `8b + 7`, in that order.
- Bit `i` of the band is `1` when `dot(hyperplane, embedding) ≥ 0`, else `0`.
- The key is the band number, a dash and the 8 bits, e.g. `"3-10110010"` (`LshConfigDoc.bandKey`).

### `insights` (insights batch)

`{_id, query, from, to, computedAt, rows}`. The rows depend on `query`:

| `query` | Row |
|---|---|
| `peak_hours` | `{hour: 0–23 UTC, eventType, events, windows}`; `windows` = 5-minute windows stored for that hour, 12 when complete |
| `trend_duration` | `{repo, alertId, start, end, durationMinutes}` (start until the alert closes; active alerts are left out) |
| `top_categories` | `{category, alerts}`; alerts without an LLM answer count as `unexplained` |
| `trending_lead` | `{repo, firstTrendingAt, alreadyTrending, peakAttention, alertId?, alertStart?, hoursEarlier?}`, one per repo on GitHub's Trending page (all languages) on the day or the day after |

- The range is a whole UTC day: `from` is its start, `to` the start of the next day. A rerun replaces the day's documents.
- `peak_hours`: the last 3 windows of a replay stay open, so hour 23 has 9 windows. Compare hours by `events / windows`.
- `trending_lead`: `firstTrendingAt` is the first archived snapshot that lists the repo (snapshots start the day before and are hours apart). `alreadyTrending` = listed before `from`. `hoursEarlier` = `firstTrendingAt` − `alertStart`, negative if Trending was first; empty without an alert or when already trending. No document for a day without archived snapshots (live mode).

### `status` (producer)

| Field | Type | Notes |
|---|---|---|
| `source` | String | `replay` or `live` |
| `speed` | Option[Int] | 1–50; empty in live mode |
| `githubTime` | Option[Instant] | event time reached |
| `lastFile` | Option[String] | last hour fully published, e.g. `"2025-03-12-15"` |
| `nextFileExpectedAt` | Option[Instant] | live mode: end of the next hour + 5 minutes (when GH Archive publishes it) |
| `delayed` | Boolean | live mode: next file more than 30 minutes late |
| `updatedAt` | Instant | |

In live mode the producer updates the document about once a minute while it waits for the next file, so `updatedAt` stays recent. A restarted live producer reads `lastFile` back and goes on with the hour after it (STA-12).

## Config

All settings are under `starstorm` in [`conf/application.conf`](../conf/application.conf), with environment overrides. Load them with `StarStormConfig.load()`, which stops with a clear message on a bad value. Each case class field in `StarStormConfig` is the key `starstorm.<section>.<field>`. Secrets come only from `.env`.

| Key | Initial value | Used by |
|---|---|---|
| `source` | `replay` or `live` | producer |
| `replay.date`, `replay.speed`, `replay.dataDir` | `2025-03-12`, 10 (1–50), `data` | producer; `dataDir` is also where live mode downloads new hours and where the baselines batch reads its files |
| `kafka.bootstrapServers`, `mongo.uri`, `mongo.database` | `localhost:9092`, `mongodb://localhost:27017`, `starstorm` (in Docker: `kafka:29092`, `mongodb://mongo:27017`) | all |
| `streaming.windowMinutes`, `streaming.watermarkMinutes`, `streaming.checkpointDir`, `streaming.maxRecordsPerBatch` | 5, 10, `checkpoints`, 100,000 | Q1, Q2, Q3 |
| `streaming.distinctUsersRsd`, `streaming.top10Epsilon`, `streaming.top10Delta` | 0.02, 0.001, 0.01 | Q1 (STA-15, STA-16) |
| `spike.rule` | `baseline` or `fixed` | Q2 |
| `spike.ratio`, `spike.minScore`, `spike.fixedMinScore`, `spike.closeAfterQuietWindows` | 5, 10, 20, 3 | Q2 |
| `attention.windowMinutes`, `attention.slideMinutes`, `attention.enrichThreshold` | 60, 5, 10 | Q3 |
| `starFarm.minStarsPerHour`, `starFarm.suspiciousShare` | 50, 0.5 | Q2 |
| `enrich.checker` | `bloom` (since STA-22) or `exact` | enricher |
| `enrich.bloomExpectedRepos`, `enrich.bloomFpp` | 50,000, 0.01 | enricher |
| `embed.modelDir`, `embed.lshSeed` | `data/models/all-MiniLM-L6-v2`, 20261207 (the seed is used only when `lsh_config` is created) | enricher |
| `github.tokens` | from `.env` | enricher |
| `llm.provider`, `llm.model`, `llm.apiKey` | `noop` until a Groq model is chosen (ERD §10), then `groq`; key from `.env` | explainer |

Thresholds are initial values, tuned on 10–11 March.

## `EnrichedRepos`: "already enriched?"

The enricher receives one through its constructor:

```scala
trait EnrichedRepos {
  def mightContain(repo: String): Boolean // false = certainly not enriched: fetch it
  def add(repo: String): Unit             // call once the status is fetched or not_found
}
```

- `true` means "probably". A Bloom filter can wrongly say yes but never wrongly no, so confirm with `repos.enrichStatus` before skipping.
- On startup, build it with `EnrichedRepos.load(database, config.enrich)`: the checker `enrich.checker` names, holding every repo of `repos` already `fetched` or `not_found` (names streamed from MongoDB, only `_id` read). Its `toString` is a line for the log.
- Two implementations, both in `common/enrich/EnrichedRepos.scala`: `BloomEnrichedRepos` (Spark's `util.sketch.BloomFilter`, sized by `enrich.bloomExpectedRepos` and `enrich.bloomFpp`; the default since STA-22) and `ExactEnrichedRepos` (a hash set, `enrich.checker = exact`). `EnrichedRepos.create(config.enrich, names)` builds either from a list of names.

## Search: free text and similar repos

Semantic search (F12, FR-014, US6) has two lookups: **free-text search** (a query typed by the user) and **similar repos** (the repos most like one stored repo). The Scala reference implementation is `enricher/similar/SimilarRepos.scala` (CLI: `SearchMain`); the future Python API must give the same results from the same data.

**Searchable repo.** A `repos` document with `embedding` (384 numbers), `textSource` and `lshBands`, written together by the enricher. `enrichStatus` is not read: a `not_found` repo that kept its embedding is searchable like any other.

**Query embedding.**
- Free text: the trimmed, non-blank query embedded with the same model and preprocessing as the stored repos: all-MiniLM-L6-v2 (`data/models/all-MiniLM-L6-v2`), its `tokenizer.json`, cut to 256 tokens, mean pooling over the attention mask, L2 normalization (`MiniLmEmbedder`).
- Similar repos: the source repo's stored `embedding`, as it is (not embedded again).

**Steps**, the same for both lookups:
1. **Band keys**: from the query embedding with the stored `lsh_config` hyperplanes and the rule in [`lsh_config`](#lsh_config-enricher-once) (16 keys). Search only reads `lsh_config`: if there is none it fails, and it never creates or changes one.
2. **Candidates**: every searchable repo whose `lshBands` contains at least one of those keys, one indexed query: `{lshBands: {$in: keys}}`, plus `_id ≠ source` for similar repos. Each repo once, however many keys it shares.
3. **Exact re-ranking**: the cosine similarity `dot(q, e) / (|q| |e|)` of the query embedding with each candidate's stored embedding (stored embeddings have length 1, so this is their dot product). A candidate whose embedding is not 384 numbers, holds NaN or infinite numbers, or is all zeros is skipped.
4. **Result**: at most 10, highest score first; equal scores by `_id` (repo name), A to Z. No minimum score: every candidate is ranked.

**Ties.** The name order applies only when two computed scores are exactly equal (the same double). Scala and Python may round the last digits of a score slightly differently, so two near-equal scores can come out in a different order in the two implementations. No tolerance is applied: scores are compared as computed.

**Each result**: the repo name, its score and a label from `textSource`: `README` for `readme`, `description only` for `description`.

**No results.**
- No repo shares a band key with the query: an empty list (US6 scenario 2), not an error.
- Similar repos of a repo not in `repos`, or of one without a usable embedding (only Q1 fields, nothing to embed, or a damaged embedding): reported as such, so the caller can tell these apart from an empty list.

## Changing a contract

1. Open a pull request that changes this file and the case classes together.
2. Everyone who reads or writes that topic or collection approves it.
3. Until it is merged, keep using the current shape.

## For review

Proposed beyond the STA-5 ticket. Please confirm or push back on STA-5 in Linear (or tell Omar); any change goes into a follow-up ticket.

| Who | Point |
|---|---|
| Ahmed, Remaa | `repo-windows` topic for Q1 → Q2 (decided 1 Dec; resolves the ERD §6.5 open decision) |
| Ahmed, Remaa | `repo-windows` and `repo_windows` hold only rows with attention > 0 |
| Ahmed | `refType` on `GhEvent`; `GhEvent.isBot` and `Attention.score` shared in `common` so Q1, Q2 and Q3 use one rule |
| Remaa | Baseline mean over all 576 windows, zeros included; `starFarmShare` on alerts; `end` = end of the last spiking window |
| Reem | The `EnrichedRepos` interface; the band-key format; `embedding` stored as doubles |
| Reem | Only about 2,756 new repos per hour have a description (not ~10k as in ERD §7), so the 20k and 100k LSH scaling points need more replayed hours |
| Everyone | The `status` collection (for the web badge, STA-7 and STA-12); lowercase values (`not_found`, `description_only`, `readme`) |
