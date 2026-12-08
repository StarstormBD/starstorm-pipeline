# Progress

Last updated: 2026-12-08 by Remaa

**Current phase: Build.** Contracts (STA-5) and the stack (STA-6) are ready, so feature tickets can start. GitHub housekeeping (default branch, CODEOWNERS) is still open.

## Key dates

| Date | Milestone |
|---|---|
| 2 Dec | Contracts fixed: event format, topic names, MongoDB shapes, sbt modules (STA-5) |
| 5 Dec | Producer → Kafka → window counts → MongoDB working end to end |
| 6–10 Dec | Progress check in class: data flowing from Kafka into Spark |
| 5–12 Dec | All areas in parallel |
| 12–14 Dec | Accuracy runs, stress test, report, demo video |
| 14 Dec 23:59 | Final submission |

## Status by area

| Area | Owner | Status |
|---|---|---|
| Setup: repo, branches, folders, documents | Omar | In progress |
| A. Ingestion and platform (Kafka, docker-compose, producer, live mode, insights, accuracy tool, Bloom filter) | Omar | In progress: contracts, stack and replay producer (STA-7) done; next STA-11 accuracy tool |
| B. Streaming counts (windows, HLL, CMS top 10, attention score) | Ahmed | In progress: Q1 window counts (STA-8) done; next STA-15 HyperLogLog, STA-16 top 10, STA-17 attention score |
| C. Alerts (baselines, alert episodes, star-farm CMS, LLM explainer) | Remaa | In progress: baselines (STA-9, PR #7) and alert episodes (STA-18) done; next STA-20 LLM explainer |
| D. Enrichment and similarity (enricher, embeddings, LSH, similar repos) | Reem | Not started |

## Done

- 2026-12-01: Repo `StarstormBG/starstorm-pipeline` created, with `main` and `dev` branches.
- 2026-12-01: Folder structure from ERD §6.5 added.
- 2026-12-01: Design documents added to `documents/` as Markdown; AGENTS.md and this file added.
- 2026-12-02: STA-5 done, merged into `dev` (PR #2): [`documents/contracts.md`](documents/contracts.md), case classes in `modules/common`, and a minimal `build.sbt` (common only). Closed without a team review; feedback goes into a follow-up ticket.
- 2026-12-02: STA-6 done, merged into `dev` (PR #3):
  - `build.sbt` with all 6 modules, their dependencies and one jar each (`sbt assembly`)
  - `conf/application.conf` with env overrides and a checked loader (`StarStormConfig.load()`)
  - circe JSON for the Kafka messages (`common/kafka/Json.scala`)
  - `docker-compose.yml` (Kafka, MongoDB, topics; pipeline and batch services under profiles), `docker/Dockerfile`
  - `scripts/download-data.sh` (72 files, 8.6 GB, done on Omar's laptop), `scripts/create-topics.sh`, `.env.example`, README run steps
  
  Checked:
  - Kafka and MongoDB come up healthy, with the 4 topics at 6/6/3/3 partitions
  - Spark encodes all 17 `common` case classes
  - circe and Spark JSON read each other back, with identical text when Spark uses `Json.SparkOptions`
  - host programs reach Kafka and MongoDB, and `sbt streaming/runMain` reads Kafka
- 2026-12-03: STA-7 done (branch `feature/sta-7-replay-producer`): the replay producer in `modules/producer` (`EventSource`/`ReplaySource`, `Trim`, `Pacer`, Kafka publisher, `status` writer) and 18 munit tests.

  Checked with a full replay of 12 March at 50x (host, Docker Kafka and MongoDB, `-Xmx512m`):
  - every one of the 24 hours took 72.0 s ± 0.1 s (US8 scenario 2), max lag 0.23 s; the whole day took 28.8 min, then the producer exited with code 0
  - Kafka received 6,005,191 events = the line count of the 24 files (0 lines skipped, none lost or doubled), spread 944k–1.09M over the 6 partitions
  - messages have the contract shape (`refType`/`description` only on CreateEvents); `status` ended at `lastFile: "2025-03-12-23"`
  - heap peaked at 317 MB live of 512 MB
- 2026-12-06: STA-8 done (branch `feature/sta-8-window-counts`): Q1 in `modules/streaming/.../windows` (`WindowsJob`, `EventStream` for reading and cleaning, shared with Q3; `WindowCounts`; `WindowsSink`) and 12 munit tests (`sbt streaming/test`; the streaming ones need Linux or winutils).

  Checked with a full replay of 12 March at 50x (Docker, Q1 killed with SIGKILL after hour 9 and restarted 30 s later), against an exact Spark batch recount of the 24 raw files:
  - `repo_windows` 267,982 rows, `windows` 285 windows (4,273 type counts), `repos` 130,276 repos: all identical to the recount, none missing or extra (FR-016)
  - `repo-windows` topic: 267,982 messages, one per row; `repos-to-enrich`: all 49,990 new repos with a description, plus 7 duplicates from the kill (at-least-once)
  - each window reached MongoDB 0.5–1 s after the watermark passed it (N2: 30 s); after the restart Q1 caught up 5 windows in 20 s
- 2026-12-08: STA-18 done (branch `feature/F4-alert-episodes`): Q2 in `modules/streaming/.../alerts` (`SpikeRule` with `BaselineRule` and `FixedThresholdRule`, chosen by `spike.rule`; `Episodes`, a `flatMapGroupsWithState` state machine per repo; `AlertsSink`; `AlertsJob`) and 16 munit tests (`sbt streaming/test`). `AlertsReplayCheck` (test scope) runs the real query over a whole day without Kafka.

  Checked on 12 March, against an independent recount of the raw files with zcat/grep/gawk (no Spark, no project code):
  - replay check: baseline rule 257 alerts on 191 repos (759 changes), fixed rule 90 alerts on 64 repos (350 changes). Every alert (start, end, peak, latest score, baseline, number of changes) is identical to the recount; no alert opened twice, changes in order, no overlapping alerts of one repo
  - microsoft/typescript-go alerts 4 times under the baseline rule (01:00–02:05 peak 58, 02:20–02:45 peak 56, 03:05–03:10 peak 45, 06:20–06:25 peak 47; it needs ≥ 41 per window, 5 × 8.14) and 10 times under the fixed rule (00:00–11:00 peak 58 and 9 shorter ones). codecrafters-io/build-your-own-x never alerts: its highest window is 16, below both 24 (5 × 4.70) and the fixed 20
  - full pipeline in Docker (producer at 50x → Q1 → Q2, spark-submit; Q2 killed with SIGKILL during hour 3 and restarted 49 s later): Q2 read Q1's 267,982 `repo-windows` rows and made 255 alerts (252 closed, 3 still active at the end, 757 `trend-alerts` messages). A gawk simulation of the episode rules on those same rows gives the identical 255 alerts and number of changes; no message was lost or sent twice across the restart (FR-016). (Fewer than the replay check's 257 because Q1's watermark drops late events and leaves the last 3 windows open.)
  - MongoDB `alerts`: 255 documents, each equal to its alert's latest change, `durationMinutes` right in all; `repos-to-enrich` got exactly one `alert` request per opened alert (255). `category`, `reason` and `explainedAt` set on 5 active alerts (as the explainer would) were still there after Q2 updated and closed them

## Next

- [ ] Ahmed, Remaa and Reem read [`documents/contracts.md`](documents/contracts.md) (their "For review" points) and reply on STA-5; any change → follow-up ticket
- [ ] Set `dev` as the default branch and protect `main` and `dev` on GitHub
- [ ] Invite Ahmed, Reem and Remaa to the org; add `CODEOWNERS` with their GitHub usernames
- [ ] Everyone: install JDK 17, sbt and Docker Desktop (at least 6 GB of memory); run README steps 1–3; copy `data/` from Omar instead of downloading
- [ ] Reem: add the embedding libraries (DJL / ONNX Runtime, tokenizer) to the `enricher` module through a PR on `build.sbt`
- [ ] Ahmed: two `WindowsStreamSpec` tests (US1 scenario 4, FR-016) take 31–44 s on Remaa's Windows laptop and fail on munit's 30 s timeout, also on `dev`. `AlertsStreamSpec` raises `munitTimeout` to 3 min for the same reason
- [ ] Tell Ahmed (Q3) and Reem (enricher): Q2 now sends `repos-to-enrich` requests with reason `alert`, one per opened alert

## Decisions

- 2026-12-01: Spike rule is score ≥ max(data-derived floor, 5 × baseline).
- 2026-12-01: A trend ends when its alert closes.
- 2026-12-01: HyperLogLog target is mean error ≤ 2%, p95 ≤ 4%.
- 2026-12-01: Topic-based insight is SHOULD.
- 2026-12-01: API and web app dropped from the current split; they will be a separate repo later.
- 2026-12-01: Branches: `dev` is default, `main` holds releases.
- 2026-12-01: Q1 window counts reach Q2 through a `repo-windows` Kafka topic; Q2 is its own streaming job (was the ERD §6.5 open decision).
- 2026-12-01: Field names are camelCase, the same in Scala, Kafka JSON and MongoDB.
- 2026-12-02: Spark jobs run in local mode (`spark-submit --master local[*]`), one container per job; no Spark cluster.
- 2026-12-02: Every pipeline service is defined in docker-compose now, under the `pipeline` and `batch` profiles, with main class names from ERD §6.5.
- 2026-12-02: circe for JSON in the plain JVM services; Spark jobs use `from_json` / `to_json` with `Json.SparkOptions`.
- 2026-12-02: Jars are built on the host (`sbt assembly`) and copied into one image per module. Spark jars leave out Hadoop and Scala, which come with the Spark 3.5.5 image.
- 2026-12-02: Omar's laptop (15.7 GB) runs the 50x stress test (ERD §10 open question).
- 2026-12-03: The producer loads and sorts each hour file whole before sending it. Lines in a file are up to 58 min out of order (4,609 in 2025-03-12-15), but every event is inside its file's hour.
- 2026-12-03: The replay exits (code 0) after hour 23; the producer container uses `restart: on-failure`, so a finished replay is never sent twice. After a crash it starts again from hour 0, and Q1's watermark drops the old events sent again.
- 2026-12-03: Kafka record timestamps are the send time, not the event time: a March 2025 timestamp would let Kafka's 7-day retention delete the data. The event time is `createdAt` in the JSON.
- 2026-12-03: munit for unit tests where a module wants them (`sbt producer/test`).
- 2026-12-06: "Up to 10 minutes late is counted" includes exactly 10 minutes: Spark drops an event whose time equals the watermark, so the watermark delay is 10 min + 1 ms (`EventStream.watermarkDelay`, shared by Q1 and Q3).
- 2026-12-06: Q1 recomputes `repos` totals from `repo_windows` inside MongoDB ($group then $merge) instead of adding to them, so a micro-batch replayed after a crash can't count twice. The enricher's fields are left as they are.
- 2026-12-06: Kafka outputs of Q1 (`repo-windows`, `repos-to-enrich`) are at-least-once: a crash can send a row again. Q2 must tolerate a repeated `repo-windows` row; the enricher already skips repos it has.
- 2026-12-06: Q1 reads at most 100k Kafka records per micro-batch (`streaming.maxRecordsPerBatch` in conf/application.conf, env `STARSTORM_MAX_RECORDS_PER_BATCH`) and uses 6 state partitions (in code: fixed in the checkpoint, so not a setting). Spark logs at WARN in the streaming jobs, our own classes at INFO: Spark's INFO lines filled several GB of container logs in one replay.
- 2026-12-06: The last 3 windows of the replay (23:45–23:55) stay open when the replay ends, because no later event moves the watermark past them. In live mode the next hour closes them.
- 2026-12-08: Q2 keeps one state per repo with an open alert (`flatMapGroupsWithState`, event-time timeout). A repo usually sends no row for a quiet window, so an alert is closed when the watermark passes the end of its 3rd quiet window (`lastSpikeEnd` + 15 min), or earlier by a quiet row that ends there. `end` = end of the last spiking window; the closing change carries the end of the 3rd quiet window as `windowEnd`.
- 2026-12-08: Q2 watermark is 20 minutes on `windowEnd`: a row older than that (a window Q1 sends again after a crash) is dropped, and a window at or before the last one processed for the repo is skipped, so repeated `repo-windows` rows change nothing. Q2 reads Kafka without `maxOffsetsPerTrigger`, so one partition can't run ahead of another and push the watermark past rows not read yet.
- 2026-12-08: Baselines are loaded once from MongoDB `baselines` when Q2 starts and broadcast; with no baselines the job stops and says to run the batch first. The fixed rule doesn't read them.
- 2026-12-08: `alerts` is written with `$set` (MongoDB connector operationType `update`, upsert), the latest change per alert per batch, so the explainer's `category`, `reason` and `explainedAt` survive Q2's updates. Q2 also sends each opened alert to `repos-to-enrich` with reason `alert`. `trend-alerts` and `repos-to-enrich` are at-least-once, like Q1's outputs.

## Open questions

- LSH scaling test (STA-13): only about 2,756 new repos per hour carry a description in 2025-03-12-15, not ~10k as ERD §7 assumes. The 20k and 100k points need more replayed hours than planned (a full day gives about 66k), or other hours. Reem to decide. Measured on 12 March: 49,990 new repos with a description in the whole day, after dropping bots and duplicates (STA-8).
