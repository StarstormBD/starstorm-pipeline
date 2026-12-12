# Progress

Last updated: 2026-12-12 by Omar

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
| A. Ingestion and platform (Kafka, docker-compose, producer, live mode, insights, accuracy tool, Bloom filter) | Omar | In progress: contracts, stack, replay producer (STA-7), live mode (STA-12), the accuracy tool's runner (STA-11), the Bloom filter (STA-22, PR #16) and the day insights (STA-14, `feature/sta-14-day-insights`, not merged yet) done; next the final replay and accuracy run, and the stress test |
| B. Streaming counts (windows, HLL, CMS top 10, attention score) | Ahmed | Q1 window counts (STA-8), Q3 attention score (STA-17), HyperLogLog distinct users (STA-15) and Count-Min top 10 (STA-16) done |
| C. Alerts (baselines, alert episodes, star-farm CMS, LLM explainer) | Remaa | Baselines (STA-9, PR #7), alert episodes (STA-18, PR #8) and star-farm CMS with the suspicious badge (STA-19, PR #14) done; LLM explainer (STA-20) in review |
| D. Enrichment and similarity (enricher, embeddings, LSH, similar repos) | Reem | In progress: F12 core merged; F6 enricher (GitHub client, `EnricherMain`, Kafka, config, Docker) done on `feature/F6-github-enricher`, not merged yet; F12 similar/search and the `lsh` accuracy experiment (STA-13) done on `feature/F12-similar-search`, not merged yet; results in `documents/search-evaluation.md`: recall@10 at production 16 × 8 is 0.64 (20k) and 0.73 (100k); search precision@5 is 0.14 strict, with 0.65 as a lenient upper bound (AI-assisted judgments based on descriptions only, reviewed by a project contributor.) |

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
- 2026-12-07: F12 core done (branch `feature/F12-embedder-lsh`, not merged yet), in `modules/enricher`:
  - `embed/`: `Embedder` trait (384 numbers, `Embedder.checked`) and `MiniLmEmbedder` (all-MiniLM-L6-v2 ONNX run by DJL 0.41.0: 256 tokens, mean pooling, L2 normalization)
  - `lsh/`: `LshIndex` (16 bands × 8 bits, band keys as in contracts.md; moved on 2026-12-11 to `modules/common/src/main/scala/starstorm/common/lsh/LshIndex.scala`, package `starstorm.common.lsh`, so the batch accuracy tool can use it) and `LshConfigStore` (writes `lsh_config` once, then only reads it; safe when several enrichers start together)
  - `RepoEnricher` and `MongoRepoStore`: embedding, `textSource` and `lshBands` written together with `$set`/upsert on the enricher's fields only; `lshBands` index; a late description-only message never replaces data from GitHub
  - `build.sbt` (enricher only): DJL libraries, munit, tests in a forked JVM; `scripts/download-model.sh` (pinned model files into `data/models/`, gitignored)

  Checked:
  - `sbt enricher/test`: 80 passed, 0 failed, 0 skipped (with the real model and a MongoDB; without MongoDB its 26 tests are skipped)
  - Scala vectors match Python sentence-transformers on 4 texts (short, over 256 tokens, emoji/Unicode, one word): cosine 1.000000000, max difference 2.4e-7
  - 200 description-only writes racing Q1-style upserts were all stored, with Q1's fields kept
- 2026-12-08: STA-9 done (branch `feature/F7-baselines`): the baselines batch job in `modules/batch/.../baselines` (`BaselinesJob`, `BaselineDays`, `GhArchive` for reading raw hour files with Spark, `Baselines`) and 9 munit tests (`sbt batch/test`). `build.sbt`: `batch` now depends on `streaming` and has munit (Omar to review in the PR).

  Checked on 10–11 March (48 files, host, local MongoDB, `sbt "batch/runMain starstorm.batch.baselines.BaselinesJob"`):
  - 227,764 repos got a baseline, all with `windows` 576 and `days` 10–11 March; the job took 95–120 s
  - an independent recount of the raw files with zcat/grep/gawk (no Spark, no project code) gave the same 227,764 repos and identical mean and stddev for every one (largest difference 0)
  - spot check (FR-006): codecrafters-io/build-your-own-x mean 4.70 ± 2.83 per window (attention in 563 of 576 windows); public-apis/public-apis 2.47 ± 1.80; highest is mannaandpoem/OpenManus 21.41 ± 13.77. Repos with no non-bot star or fork in the 2 days have no document
  - a rerun replaced every document and deleted only a planted document from an "earlier run"

  Checked in Docker (`sbt assembly`, `docker compose --profile batch run --rm batch-baselines`, spark-submit in the Spark 3.5.5 image), each run compared with the independent recount:
  - replay mode: the same 227,764 baselines, identical to the host run and the recount; it deleted exactly the 5,735 documents of the earlier live run that it didn't replace
  - live mode (`-e STARSTORM_SOURCE=live`, 2026 files from `scripts/download-data.sh`), processed day = today in UTC:
    - at 23:41 UTC on 7 Dec it used 5–6 Dec; with 5 Dec not downloaded it logged the 24 missing files and used 288 windows (3,773 repos); with all 48 files, 576 windows (6,928 repos)
    - at 00:05 UTC on 8 Dec it used 6–7 Dec; 2026-12-07-23 was not yet published, so it logged that one file and used 564 windows (6,456 repos)
    - every run: mean and stddev identical to the recount for every repo (largest difference 0); 20–60 s per run (2026 hour files are 3–4 MB, not ~100 MB)
- 2026-12-08: STA-18 done (branch `feature/F4-alert-episodes`): Q2 in `modules/streaming/.../alerts` (`SpikeRule` with `BaselineRule` and `FixedThresholdRule`, chosen by `spike.rule`; `Episodes`, a `flatMapGroupsWithState` state machine per repo; `AlertsSink`; `AlertsJob`) and 16 munit tests (`sbt streaming/test`). `AlertsReplayCheck` (test scope) runs the real query over a whole day without Kafka.

  Checked on 12 March, against an independent recount of the raw files with zcat/grep/gawk (no Spark, no project code):
  - replay check: baseline rule 257 alerts on 191 repos (759 changes), fixed rule 90 alerts on 64 repos (350 changes). Every alert (start, end, peak, latest score, baseline, number of changes) is identical to the recount; no alert opened twice, changes in order, no overlapping alerts of one repo
  - microsoft/typescript-go alerts 4 times under the baseline rule (01:00–02:05 peak 58, 02:20–02:45 peak 56, 03:05–03:10 peak 45, 06:20–06:25 peak 47; it needs ≥ 41 per window, 5 × 8.14) and 10 times under the fixed rule (00:00–11:00 peak 58 and 9 shorter ones). codecrafters-io/build-your-own-x never alerts: its highest window is 16, below both 24 (5 × 4.70) and the fixed 20
  - full pipeline in Docker (producer at 50x → Q1 → Q2, spark-submit; Q2 killed with SIGKILL during hour 3 and restarted 49 s later): Q2 read Q1's 267,982 `repo-windows` rows and made 255 alerts (252 closed, 3 still active at the end, 757 `trend-alerts` messages). A gawk simulation of the episode rules on those same rows gives the identical 255 alerts and number of changes; no message was lost or sent twice across the restart (FR-016). (Fewer than the replay check's 257 because Q1's watermark drops late events and leaves the last 3 windows open.)
  - MongoDB `alerts`: 255 documents, each equal to its alert's latest change, `durationMinutes` right in all; `repos-to-enrich` got exactly one `alert` request per opened alert (255). `category`, `reason` and `explainedAt` set on 5 active alerts (as the explainer would) were still there after Q2 updated and closed them

- 2026-12-08: STA-11 runner done (branch `feature/F8-eval-runs`): the accuracy tool in `modules/batch/.../eval` (`Experiment` trait, `Experiments` list, `EvalContext` for the day's events, `Errors` and `Score` for the error measures, `EvalRunner`, `EvalRunsStore` for `eval_runs`, `EvalCharts` for the SVG charts and table) and 31 munit tests (`sbt batch/test`, 40 with the baselines tests; the 2 `eval_runs` store tests need a MongoDB and are skipped without one). No experiment is registered yet: each owner adds theirs (Next). `ExampleExperiment` (test scope) is a complete one to copy: Spark's `approx_count_distinct` against `countDistinct` per 5-minute window.

  Checked on 12 March (host, local MongoDB, scratch database, `EvalRunnerCheck` = the real job with only `ExampleExperiment`, 3 repeats):
  - the job read the 24 hour files and cached 4,644,147 cleaned events in 55 s; an independent recount with zcat/gawk (no Spark, no project code) gives the same: 6,005,191 lines, 0 outside the day, 1,361,043 bot events, 1 repeated id, 4,644,147 kept
  - 3 `eval_runs` documents with the contract shape, over all 288 windows: rsd 1% → mean relative error 0.48% (p95 1.14%) with 12.8 KB; 2% → 1.16% (p95 2.89%) with 3.2 KB; 5% → 3.70% (p95 9.11%) with 416 B; exact 777.1 KB (the busiest window's set of logins). The whole job took 82 s
  - `EvalCharts` wrote `hll.svg` and `accuracy.md`; the SVGs were rendered and checked by eye, including a higher-is-better (recall) chart from made-up rows; the 4 structures with no runs are reported as missing their 3 settings

  Checked in Docker on 9 Dec (`sbt assembly`, `docker compose --profile batch run --rm batch-eval`, spark-submit in the Spark 3.5.5 image, default 1 GB driver):
  - with no experiment registered, the service starts, prints that there is nothing to run and exits with code 0
  - with `ExampleExperiment` (test jar mounted and added with `--jars`, scratch database): exit 0 in 2 min 5 s; the same 4,644,147 events (loaded in 80 s; they fit in the 434 MiB of storage memory, nothing evicted); the same 3 documents as on the host, with identical errors; stored types as in contracts.md (memory and time as Int64, `runAt` a date). `EvalCharts` on the host, reading the Docker MongoDB, gave the same table rows apart from the times
  - times depend on the machine: rsd 1% took 1,907 ms against 1,611 ms for exact on the host, but 2,380 ms against 3,230 ms in Docker. The report should give times from one environment and say which
- 2026-12-09: STA-17 done (branch `feature/sta-17-attention-queue`): Q3 in `modules/streaming/.../attention` (`AttentionJob`, `AttentionScores`): each repo's attention (stars + 2 × forks, distinct non-bot users) over a 1-hour window sliding every 5 minutes, with Q1's cleaning and watermark. Repos with attention ≥ `attention.enrichThreshold` (10) go to `repos-to-enrich` with reason `attention` and `at` = window end. Own checkpoint `q3-attention`. Q1's Kafka writer is now shared as `WindowsJob.startEnrichRequests`, and its distinct-user count as `WindowCounts.distinctUsers`. 5 munit tests (`AttentionScoresSpec`), one of them a stop and restart from the checkpoint.

  Checked on the full 12 March day in Docker (Q3 reading the 6.0M events already on `github-events`, fresh checkpoint), against an exact Spark recount of the 24 raw files:
  - 22,841 `attention` requests, identical to the recount, no duplicates
  - 679 distinct repos in the day, 100 in 15:00–16:00 (STA-17 estimated about 104)
  - the 392 (repo, window) pairs ending after 23:45 stay open, like Q1's last windows
- 2026-12-09: STA-15 done (branch `feature/sta-15-hll-distinct-users`): Q1's third query, `q1-window-users` (`WindowCounts.windowUsers`): distinct non-bot users per 5-minute window across all repos, HyperLogLog++ (`approx_count_distinct`, rsd = `streaming.distinctUsersRsd`, 0.02) and exact, into `windows.distinctUsersApprox` and `distinctUsersExact`. `HllExperiment` in `batch/eval`, added to `Experiments.All`. 3 munit tests (`WindowStatsSpec`).

  Checked on the full 12 March day in Docker against an exact Spark recount of the 24 raw files: 285 windows, the exact distinct users identical in all 285. Accuracy runs (`EvalRunner hll`, in `eval_runs`; memory per window, time = median of 3):

  | rsd | error | approx memory | exact memory | approx / exact time |
  |---|---|---|---|---|
  | 0.01 | mean 0.48%, p95 1.14%, max 1.60%; all windows within 2% | 12.8 KB | 777 KB | 1,178 / 1,232 ms |
  | 0.02 (Q1) | mean 1.16%, p95 2.89%, max 4.43%; 82% of windows within 2% | 3.2 KB | 777 KB | 546 / 1,232 ms |
  | 0.05 | mean 3.70%, p95 9.11%, max 17.6% | 416 B | 777 KB | 348 / 1,232 ms |

  For the report: rsd 0.02 meets the team's target (mean ≤ 2%, p95 ≤ 4%) with a 3.2 KB sketch per window, 240 times smaller than the set of logins an exact count holds (777 KB in the busiest window). 0.01 is 4 times larger for an error we don't need; 0.05 misses the target (p95 9%).
- 2026-12-09: STA-16 done (branch `feature/sta-16-cms-top10`): `WindowsSink` adds each window's `top10Exact` and `top10Approx` to `windows`. `Top10` feeds each repo's attention into a Count-Min Sketch (ε = `streaming.top10Epsilon` 0.001, δ = `streaming.top10Delta` 0.01: width 2,719, depth 5) and keeps a 10-entry heap. Fewer than 10 active repos: only those; no stars or forks: both lists empty. `CmsTop10Experiment` in `batch/eval`, added to `Experiments.All`. 9 munit tests (`Top10Spec`, one more in `WindowStatsSpec`).

  Checked on the full 12 March day in Docker against an exact Spark recount of the 24 raw files:
  - exact top 10 identical in all 285 windows (2,850 entries); the Count-Min top 10 equal to the exact one in every window (SC-002: 9 of 10)
  - Q1 caught up the whole day in about 5 minutes; each micro-batch's writes took 2.0 s on average, 9.6 s at most (US1 scenario 1: 30 s)
  - accuracy runs (`EvalRunner cms_top10`, in `eval_runs`; memory per window, time = median of 3):

    | width (depth 5) | top-10 overlap | approx memory | exact memory | approx / exact time |
    |---|---|---|---|---|
    | 500 | 9.51 / 10 on average, min 7; 92% of windows ≥ 9 | 20.8 KB | 113 KB | 5,430 / 6,452 ms |
    | 2,719 (Q1) | 10 / 10 in every window | 107.5 KB | 113 KB | 5,605 / 6,452 ms |
    | 5,000 | 10 / 10 in every window | 196.6 KB | 113 KB | 5,413 / 6,452 ms |

  For the report: with ε = 0.001 and δ = 0.01 (width 2,719, depth 5) the approximate top 10 equals the exact one in all 288 windows. A 5-minute window has only about 1,000 repos with stars or forks, so the exact counters (113 KB) are no bigger than this sketch (108 KB); width 500 (21 KB) already meets SC-002 (9.51 on average) but drops to 7 in some windows. We keep ε = 0.001: the sketch's size doesn't grow with the number of repos, so a busier day or a longer window costs no more memory, while the exact counters grow with every repo.

- 2026-12-09: STA-19 done (branch `feature/F11-star-farm-cms`): the star-farm Count-Min Sketch and the suspicious badge in Q2 (`streaming/.../alerts/StarFarm.scala`, `Episodes`, `AlertsSink`, `AlertsJob` also reading `github-events`), `alerts.starFarmShare` filled, the `cms_star_farm` experiment (`batch/eval/StarFarmExperiment.scala`, in `Experiments.All`), 8 new Q2 tests (US4 scenarios 1 and 2, the hour, repeats, state and pruning, a stream test) and 4 for the experiment. All 25 alerts tests pass, and all eval tests.

  Checked on 12 March (`AlertsReplayCheck`: the real Q2 query fed the day's windows and 262,314 stars, compared with an exact recount):
  - with 50 stars/hour (config): 36 star-farm accounts that day, none of them starred an alerted repo, so 0 suspicious alerts under either rule; badge and exact counts agree on all 257 (baseline) and 90 (fixed) alerts
  - with 10 stars/hour (`--min-stars=10`, to exercise the badge): 914 star-farm accounts; 75 alerts have star-farm stars (Q2 and exact: the same 75), 65 suspicious (baseline rule) and 5 (fixed); Q2's share equals the exact share on every alert (largest difference 0.0000)
  - hand check of the top 20 suspicious alerts at 10 stars/hour: 19 are game-cheat and "executor" repos (Fortnite, Roblox, CS2, GTA) starred by about 150 throwaway accounts, all under 50 stars that day; 94 of them had 20-49 stars in the hour they starred, the rest 10-19; 1 false positive, `leanprover/lean4`, whose episode had a single star from an account with 11 stars that hour (share 1/1)
  - StarScout (He et al., ICSE 2026) covers July 2019 to December 2024, so not 12 March 2025; not compared
  - accuracy runs (`EvalRunner cms_star_farm --repeats=3`, host, about 169,000 accounts): width 500 → count_error 4.11 (p95 9.0), 9 of 36 star farms false, 237 KB; width 2,719 → 0.0156 (p95 0), none misclassified, 1.2 MB; width 5,000 → 0.0011, none misclassified, 2.3 MB; exact 976 KB; about 2.3 s each side. A Count-Min estimate never undercounts, so no star farm is missed at any width. Memory is the 12 sketches of the busiest hour: Spark's sketch keeps 64-bit counters (108 KB per sketch at width 2,719, not the 54 KB in ERD §7), and with only about 11k stars an hour the exact maps are smaller than the sketches
- 2026-12-09: STA-12 done (branch `feature/sta-12-live-mode`): live mode in `modules/producer` (`GhArchiveLiveSource`, `HourDownloader` with the JDK's HTTP client, live fields in the `status` document, resume from `status.lastFile`), `scripts/live-baselines.sh` for the nightly baselines, README "Live mode" steps, and 14 new munit tests (32 in `sbt producer/test`). On a fake clock, the tests cover: hours sent as published, expected time and `delayed` after 30 minutes, a missing hour (and two in a row) skipped once a later one is out, resume and catch-up, damaged and failed downloads, and the HTTP downloader against a local server.

  Checked on the host (local Kafka, scratch MongoDB database), 9 Dec 19:40 UTC:
  - the producer started with 2026-12-09-18, the hour that ended most recently: downloaded and sent in 0.5 s; Kafka got 3,208 messages = the file's 3,209 lines minus 1 with an empty `repo` (Trim skips it)
  - `status`: `source: live`, no `speed`, `lastFile` 18, `nextFileExpectedAt` 20:05, `delayed: false`, refreshed every minute while waiting
  - producer killed hard and started again: it resumed after hour 18 and sent nothing twice (Kafka end offsets unchanged)

  Checked in Docker (a separate Compose project with its own volumes, `STARSTORM_SOURCE=live`, producer + Q1 + Q2 + Q3), against an independent recount of the raw files with zcat/gawk (no project code):
  - `scripts/live-baselines.sh --once` downloaded 7–8 Dec (48 files, 166 MB) and wrote 7,286 baselines over 576 windows in 20 s; Q2 loaded them at start
  - hour 18 was already in `data/` and sent from there. Hour 19 was asked for at 20:05:00, not out yet (GH Archive: 20:05:03), asked again at 20:06:00, downloaded and sent (3,288 events in 0.3 s)
  - `github-events` 6,496 = both files' lines minus the 1 bad line. Q1: all 21 closed windows (18:00–19:40) identical to the recount (events per type, distinct users; `repo_windows` rows and attention per window); 295 `repo_windows` rows = 295 `repo-windows` messages; top 10 filled in every window, approximate equal to exact in all 21. The last 3 windows (19:45–19:55) stay open until hour 20 arrives
  - Q2 and Q3 ran on live data with 0 alerts and 0 attention requests. That is right for this data: the busiest repo-window has attention 2 (alert floor `spike.minScore` 10), the busiest repo-hour 4 (`microsoft/vscode`; Q3 threshold 10), and the highest live baseline is 0.23 per window. See Open questions
- 2026-12-10: STA-22 done (branch `feature/sta-22-bloom-filter`, not merged yet): the enricher's "already enriched?" Bloom filter.
  - `common/enrich/EnrichedRepos.scala`: `BloomEnrichedRepos` (Spark's `util.sketch.BloomFilter`, sized by `enrich.bloomExpectedRepos` and `enrich.bloomFpp`), `EnrichedRepos.create` (picks by `enrich.checker`) and `EnrichedRepos.load(database, config.enrich)`, which rebuilds the checker at startup from the `repos` already `fetched` or `not_found` (names streamed, only `_id` read). `enrich.checker` is now `bloom` in `conf/application.conf`; contracts.md updated.
  - `build.sbt`: `common` gets `spark-sketch` 3.5.5, `mongodb-driver-sync` 5.1.4 (the version `batch` already resolved) and munit.
  - Accuracy tool: `BloomExperiment` in `batch/eval`, added to `Experiments.All`; `Experiment.prepare` (untimed, run once before the exact side) and `EvalContext.memo`.
  - Tests: 8 in `sbt common/test` (US3 scenario 2 at the checker level, restart, 0 false negatives and about 1% false positives at 50k names, Spark's sizing, `load` against MongoDB: 2 skipped without one), 6 for the experiment and 2 for `prepare`/`memo`.

  Accuracy runs on 12 March (host, `sbt "batch/runMain starstorm.batch.eval.EvalRunner bloom"`, local MongoDB, time = median of 3). The filter is filled to its design load: the day's first 50,000 distinct repos (by first event) are the members; all 903,298 repos of the day are then asked about, so 853,298 are known absent. An independent recount of the raw files with zcat/gawk (no project code) gives the same 903,298 repos with a non-bot event (6,005,191 lines, 1,361,043 bot events).

  | fpp (n = 50,000) | false-positive rate | false negatives | bits / hashes | approx memory | exact memory | approx / exact time |
  |---|---|---|---|---|---|---|
  | 0.05 | 5.001% | 0 | 311,808 / 4 | 38.2 KB | 3.6 MB | 117 / 183 ms |
  | 0.01 (config) | 0.996% | 0 | 479,296 / 7 | 58.6 KB | 3.6 MB | 197 / 183 ms |
  | 0.001 | 0.092% | 0 | 718,912 / 10 | 87.9 KB | 3.6 MB | 145 / 183 ms |

  For the report: we size the filter for n = 50,000 repos at p = 1%. On 12 March the enricher fetches at most about 870 distinct repos (679 reach attention 10 in Q3, 191 are alerted), so 50,000 covers about two months at the replay's rate before the filter reaches its design load, and far longer at live 2026 rates. Even filled to that load, 0.996% of absent repos are wrongly reported as enriched (SC-003: ≤ 1%), with 58.6 KB against 3.6 MB for a hash set of the same 50,000 names (62 times smaller). There were no false negatives in any run, so no repo is ever skipped wrongly; a false positive only costs one `repos.enrichStatus` lookup. 0.1% would take 50% more memory to save lookups that are already cheap; 5% misses SC-003. The filter is not faster than the hash set (building it and asking about all 903,298 repos takes 117–197 ms, against 183 ms), since each lookup hashes the name 4–10 times; the gain is memory, and it stays the same however many repos the pipeline has seen.

  Checked in Docker (`batch-eval`, spark-submit in the Spark 3.5.5 image, default 1 GB driver, scratch database; in Git Bash with `MSYS_NO_PATHCONV=1`): exit 0 in 4 min 11 s (events loaded in 162 s, keys collected in 16 s more, both not counted). The same 3 documents as on the host: identical false-positive rates, 0 false negatives, 853,298 negatives and memory; stored types as in contracts.md. Only the times differ: exact 78 ms, approx 115–179 ms. The report should give the times of one environment (the full `batch-eval` run).

  `EvalCharts` wrote `bloom.svg` (rendered and checked by eye: the 3 settings from 5% at 38 KB to 0.09% at 88 KB, the exact answer at 3.6 MB) and the table. Two fixes to the table on the way: extra measures were all shown in the error's unit, so counts read as percentages (`hashes 700.0%`; also the star-farm `misclassified` and `exact_farms`). Now p50, p95, max, min and names ending in `pct`, `rate` or `fpp` use the error's unit and everything else is a plain number. Error values under 1% are shown with 3 significant digits (0.996%, no longer "1.00%"). 2 new tests (`sbt batch/test`: 54 pass).

  Not checked yet: US3 scenario 2 end to end needs Reem's `EnricherMain`.
- 2026-12-10: F6 done (branch `feature/F6-github-enricher`, not merged yet): the enricher service, in `modules/enricher`:
  - `github/`: `GitHubClient` trait and `RestGitHubClient` (sttp): `/repos/{owner}/{repo}` for description and topics, then `/readme` as raw text (2 calls per repo). Up to 4 tokens from `GITHUB_TOKENS`, each call on the token with the most calls left (`x-ratelimit-*` headers); all used up → waits until the earliest reset and goes on; secondary limits (403/429, `retry-after`) rest that token; a refused token (401) is dropped. Not found only when GitHub clearly says so: 404, 410, redirects (renamed), 451, and a 403 with GitHub's blocked-repo answer ("Repository access blocked" or a `block` object); 404 on `/readme` → no README. GitHub unavailable (network errors, 5xx, any other 403, an unreadable 200) → the same request is retried without limit, waiting 2 s doubling to 5 min; another 4xx (400, 422) → `GitHubRejected`. Tokens never logged
  - `EnrichProcessor`: `description_only` embedded with no GitHub call; `attention`/`alert` fetched once (`EnrichedRepos.mightContain`, a "yes" confirmed with `repos.enrichStatus`), stored as `fetched` or `not_found`, then `add`ed; a README over 15 MiB is treated as missing (description embedded instead). Skipped (logged, committed) only when a message can never succeed: bad JSON, unknown reason, malformed name, `GitHubRejected`, the model failing on the text. Never skipped because GitHub is down. Errors that hit every message (MongoDB down, all tokens refused) and a stop are thrown, so the message isn't committed
  - `EnrichConsumer` and `EnricherMain`: consumer group `starstorm-enricher`, 10 messages per poll (`max.poll.records`), one at a time, offset committed only after the message is processed (at-least-once). `KafkaPollingSleeper`: every GitHub wait (rate limit, outage) keeps polling Kafka with the partitions paused, so the consumer stays in its group however long GitHub takes; `max.poll.interval.ms` = 30 min only has to cover 10 messages without waits. Startup: `lshBands` index, `lsh_config`, `EnrichedRepos.load`, model, GitHub client; clean stop on SIGTERM, also during a GitHub wait
  - Shared files (for Omar to review): `embed.modelDir` and `embed.lshSeed` in `conf/application.conf`, `EmbedConfig` in `StarStormConfig` and `ConfigLoader`, the config table in contracts.md; `docker-compose.yml` enricher: `data/models` mounted read-only, `-DDJL_CACHE_DIR=/tmp/djl` (the `spark` user's home doesn't exist in the image, so DJL's default cache can't be created); README step 2 runs `scripts/download-model.sh`
  - `sbt clean enricher/test common/test`: enricher 132 passed, 0 failed, 0 skipped (52 new: 23 `RestGitHubClientSpec` against a local fake GitHub with a fake clock, 16 `EnrichProcessorSpec`, 10 `EnrichConsumerSpec` on Kafka's `MockConsumer`, 2 `KafkaPollingSleeperIntegrationSpec` on a real broker, 1 `isEnriched` test on MongoDB); common 8 passed; all modules compile. The real-Kafka tests run only with `STARSTORM_TEST_KAFKA` set (e.g. `localhost:9092`), the MongoDB tests only with a MongoDB (`STARSTORM_TEST_MONGO_URI`, default localhost:27017); otherwise they are skipped
  - Checked end to end with the assembled jar (Kafka in Docker, a local MongoDB, real GitHub anonymously): 6 messages → 2 fetched (README embedded), 1 duplicate skipped with no call, 1 `not_found`, 1 description-only, 1 bad JSON skipped; 5 GitHub calls. After a restart the Bloom filter held the 3 enriched repos, old messages were not read again, and a new request for a fetched repo made 0 calls. Then in Docker (`docker compose --profile pipeline up enricher`, a separate Compose project): model mount and DJL cache work for the `spark` user, repos stored as above, clean stop
  - `KafkaPollingSleeperIntegrationSpec` (real Kafka, `max.poll.interval.ms` cut to 3 s, an 8 s wait): with the sleeper the consumer stays in its group and commits; with a plain sleep Kafka logs "consumer poll timeout has expired" and the commit fails (CommitFailedException). After the 10-message batches: 13 messages in 2 batches, lag 0 on all 3 partitions

- 2026-12-11: STA-20 done (branch `feature/F10-llm-explainer`): the LLM explainer in `modules/explainer` (`llm/`: `LlmClient`, `GroqClient`, `NoopLlmClient`; `Explainer`, `MongoStores`, `ExplainerMain`), 14 munit tests (US3 scenarios 4 and 5, waits, retries, one call per repo, the Groq request and every kind of answer, with a stubbed HTTP backend), and `GroqLiveCheck` (test) to try models on the real API.

  Checked against the real Groq API and Docker Kafka and MongoDB, on a scratch database with 10 alerts of the 12 March run and their 8 repos as GitHub returned them on 11 Dec:
  - `llm.provider = noop`: the 10 alerts wait, 0 calls, nothing written
  - then `groq` with `qwen/qwen3.8-27b`: 6 alerts explained with 4 calls (the 3 `microsoft/typescript-go` alerts share one answer: `dev_tool`); `toche7/AbdulPDFs` and `toche7/streamBot` `ai_agent`, `korolkatkah/modelsmarketplace` `other`. The 4 alerts whose repo has no README or description (2 fetched empty, 2 `not_found`) stay without a reason. Q2's fields stay as they were; `explainedAt` is a date
  - models tried on 4 sample repos: `qwen/qwen3.8-27b` 4 of 4 right; `openai/gpt-oss-20b` 0 of 4 and `openai/gpt-oss-120b` 2 of 4, the rest refused by Groq's JSON check (`json_validate_failed`, now retried like an answer off the list)

- 2026-12-12: STA-14 done (branch `feature/sta-14-day-insights`): the day insights batch job in `modules/batch/.../insights`.
  - `InsightQueries`: the four insights as Spark SQL text over views of `windows`, `repo_windows`, `alerts` and the Trending pages, with named parameters. `InsightsJob` (`batch-insights`) stores one `insights` document each, replaced on a rerun. `InsightCharts` writes one SVG each and `insights.md` (the numbers as tables) into `data/insights/`.
  - Trending: `scripts/download-trending.sh` reads the Wayback Machine's snapshots of github.com/trending into `modules/batch/src/main/resources/trending/2025-03-12.jsonl` (committed: 14 snapshots from 11–13 March, 29 repos on the page on 12–13 March).
  - Live mode: `scripts/live-insights.sh` runs the job now and then every hour at 10 past.
  - Contract (`insights` rows, nobody reads them yet): `windows` added to `peak_hours`; `trending_lead` defined; alerts without a category counted as `unexplained`.
  - Tests: 21 in `sbt batch/test` (8 for the SQL on small tables, 5 for the job, 4 of them need a MongoDB, 8 for the charts).

  Checked on a full replay of 12 March (Docker, separate Compose project, 50x: producer, Q1 and Q2, then the enricher with a real GitHub token and the explainer with Groq; `batch-insights` by spark-submit):
  - Q1 and Q2 gave the same numbers as on 6 and 8 Dec: 285 windows, 267,982 `repo_windows`, 255 alerts (252 closed, 3 still active)
  - peak hours: all 360 hour × event type counts (4,606,460 events) identical to a zcat/gawk recount of the raw files; also run in the middle of the replay, where the 240 counts of the 16 complete hours were already right
  - trend durations: 252 rows, each equal to its alert's `end` − `start`; Trending: peaks equal to `repo_windows`, and the 3 alerted repos and their start times as found beforehand from the raw files alone
  - live mode: with no window yet the script reports the error and exits 1; with windows it stores three insights and leaves Trending out

  Results for the report (`data/insights/`):
  - **Peak hours:** most activity peaks between 13:00 and 17:00 UTC (pushes 16:00, pull requests, reviews and issues 14:00). Stars and forks don't follow: stars peak at 08:00, forks at 02:00, and both are lowest at 23:00. Releases peak at 03:00 only because a handful of accounts published hundreds each in that hour.
  - **Trend duration:** median 5 minutes, 9 in 10 end within 20 minutes, 172 of 252 (68%) last a single window. The longest is openai/openai-agents-python, 405 minutes (launched the evening before). 8 of the 45-minute trends are game-cheat repos that all start at 17:15 and end at 18:00: one coordinated star campaign.
  - **Categories:** 126 of the 255 alerts (81 of 189 repos) got a category: learning resource 56, dev tool 26, other 24, AI agent 19, security 1, MCP server or skill 0. The other 129 have none because there is no text to judge: 93 of their 108 repos are no longer found on GitHub (deleted, renamed or blocked) and 15 have neither a README nor a description. Of all 189 alerted repos, 100 (53%) are `not_found` today (SC-006). The explainer needed 87 Groq calls on the free tier, and waited out 6 rate limits.
  - **GitHub Trending (SC-005):** we alerted on 3 of the 29 repos on the Trending page on 12–13 March (10%): camel-ai/camel, PatrickJS/awesome-cursorrules and deepseek-ai/awesome-deepseek-integration. All 3 were already on the page on 11 March, before our data starts, and none of the 12 repos new on the page alerted, so there is no "hours earlier" to report. The two measure different things: Trending rewards stars spread over the day (none of the 12 passed 7 attention in 5 minutes; an alert needs at least 10), our rule catches bursts. The other way round, microsoft/typescript-go, our strongest launch of the day (alert at 01:00, about 6,000 attention), is in no archived Trending page, not even Go's. A second archive (antonkomarev/github-trending-archive) has the same lists.

  All module tests run on 12 Dec (Windows): common 16, producer 32, explainer 14, streaming 54, batch 104 of 105, enricher 167 of 170 (2 skipped without a test Kafka). The 2 failures are in tests that assume Linux, not in the code; see Next.

- 2026-12-12: STA-23 measured at 10x and 50x on Omar's PC, full pipeline (branch `feature/sta-23-stress-test`); the ticket stays open for 10x on an 8 GB laptop. Report: [`documents/stress-test.md`](documents/stress-test.md).
  - 10x: sustained. Every query keeps up, 282 of 285 windows and 254 of 255 alerts within 30 s of the watermark (N2), windows, `repo_windows` and all 255 alerts identical to the STA-14 run. The enricher and explainer kept up too
  - 50x: not sustained. `q1-windows` processed 2,550 events/s of 3,471, was up to 1.56M events behind and caught up 3.7 min after the replay; the other four queries kept up. 143 of 285 windows and 116 of 257 alerts took over 30 s (N2)
  - The same image with only producer, Q1 and Q2 (the STA-14 run) keeps up at 50x: median 8.8 s from the closing event to MongoDB, against 327 s. The limit is 6 cores and the memory, shared by everything
  - 50x: all 285 windows and 267,982 `repo_windows` rows identical to the STA-14 run, but 257 alerts instead of 255: 3 repos wrong, because Q2 read a later window of a repo before an earlier one (see Next)
  - The containers use about 6.2 GB at both speeds, so we expect the full pipeline not to fit on an 8 GB laptop with the current settings

## Next

- [ ] Ahmed and Remaa: alerts can come out wrong when Q1 falls behind (STA-23). Q1 writes several windows of a repo to `repo-windows` out of order, and if Q2 reads the write half done it skips the earlier window or closes the alert too early. Proposed, not tested: in `WindowsSink.publishRepoWindows`, partition by repo and sort by `windowStart` before writing. Details: [`documents/stress-test.md`](documents/stress-test.md#wrong-alerts-for-3-repos-at-50x)
- [ ] STA-23: 10x run on an 8 GB laptop, with smaller memory settings or only the producer, Q1 and Q2 (2.4 hours; nobody named yet), and 50x again with the enricher limited to one core
- [ ] Omar: before the final replay below, note that a full-pipeline run at 50x gave wrong alerts for 3 repos and one at 10x got all 255 right. Use 10x, or start the enricher, explainer and Q3 after the replay, and check for 255 alerts
- [ ] Ahmed, Remaa and Reem read [`documents/contracts.md`](documents/contracts.md) (their "For review" points) and reply on STA-5; any change → follow-up ticket
- [ ] Set `dev` as the default branch and protect `main` and `dev` on GitHub
- [ ] Invite Ahmed, Reem and Remaa to the org; add `CODEOWNERS` with their GitHub usernames
- [ ] Everyone: install JDK 17, sbt and Docker Desktop (at least 6 GB of memory); run README steps 1–3; copy `data/` from Omar instead of downloading
- [x] Reem: add the embedding libraries (DJL / ONNX Runtime, tokenizer) to the `enricher` module through a PR on `build.sbt` (on `feature/F12-embedder-lsh`)
- [x] Reem: open the F12 core PR into `dev` (merged, PR #6)
- [x] Reem (integration): F6 GitHub client (`github/`: README, description, topics, rate limit, not found)
- [x] Reem (integration): `EnricherMain`: Kafka consumer for `repos-to-enrich`, `EnrichedRepos` check, `LshConfigStore` and `MongoRepoStore.ensureIndexes` at startup, and the oversized-README fallback
- [x] Reem (integration): config (`starstorm.embed.modelDir`, LSH seed) in `conf/application.conf` and `StarStormConfig`
- [x] Reem (integration): Docker: mount `data/models/` read-only in the enricher container; check DJL's native library cache works for the `spark` user
- [ ] Reem (integration): add "larger than 15 MiB" to the `readme` field in contracts.md and `Documents.scala`
- [x] Ahmed: two `WindowsStreamSpec` tests (US1 scenario 4, FR-016) take 31–44 s on Remaa's Windows laptop and fail on munit's 30 s timeout, also on `dev`. Fixed with STA-17: `SparkSuite` raises `munitTimeout` to 3 min for every Spark suite in `streaming`
- [ ] Omar: review the shared files changed for STA-15 and STA-16 (`streaming.distinctUsersRsd`, `streaming.top10Epsilon`, `streaming.top10Delta` in `conf/application.conf`, `StreamingConfig`, `ConfigLoader`, contracts.md) and `HllExperiment` and `CmsTop10Experiment` in `batch/eval`
- [ ] Reem: open the F6 PR into `dev`
- [ ] Omar: review the shared files changed for F6: `embed` section in `conf/application.conf`, `EmbedConfig` in `StarStormConfig`/`ConfigLoader`, the config row in contracts.md, the enricher service in `docker-compose.yml`, README step 2
- [ ] Reem: check US3 scenarios 1–3 on the 12 March replay with real tokens (README shown once, not fetched again, not-found share for SC-006)
- [ ] Tell Ahmed (Q3) and Reem (enricher): Q2 now sends `repos-to-enrich` requests with reason `alert`, one per opened alert
- [ ] Tell Remaa: in live mode `scripts/live-baselines.sh` reruns the baselines every night at 00:30 UTC and then restarts `q2-alerts`, since Q2 loads baselines only at start (STA-12). Nothing to change in Q2
- [x] Reem (integration): in `EnricherMain`, build the checker with `EnrichedRepos.load(database, config.enrich)` (STA-22; `enrich.checker` is now `bloom`) and log its `toString`; call `add` once a repo is `fetched` or `not_found`; on `mightContain == true`, confirm with `repos.enrichStatus` before skipping
- [ ] Everyone, after pulling STA-22: run `sbt clean assembly` once. sbt-assembly 2.3.0 doesn't notice a dependency that arrives through `common` (here `spark-sketch`) and reuses its old list: the enricher jar would miss `BloomFilter` and fail at startup. A clean build includes it
- [ ] Each structure owner (STA-11, F8): write one `Experiment` in `modules/batch/.../eval/` with 3+ settings and add it to `Experiments.All`, in your own PR. Copy `ExampleExperiment` (tests). Ahmed: `hll` (STA-15) and `cms_top10` (STA-16), both done; Remaa: `cms_star_farm` (STA-19), done; Omar: `bloom` (STA-22), done; Reem: `lsh` (STA-13), done on `feature/F12-similar-search`; not in `Experiments.All` (decided 2026-12-12, so a plain `batch-eval` never needs its files or 8 GB): run it with `sbt "batch/runMain starstorm.batch.eval.LshExperiment --date=2025-03-12 --repeats=3"` after `LshCorpus` and `EmbedCorpus embed` (see `documents/search-evaluation.md`). Try yours alone with `sbt "batch/runMain starstorm.batch.eval.EvalRunner <structure> --repeats=1"`
- [ ] Reem: two tests fail on a Windows checkout, the code is fine: `SearchMainSpec` "search output" compares with a multi-line string, which has CRLF line ends there (e.g. `.replace("\r\n", "\n")`); `LshCorpusSpec` "arguments" expects `x/c.jsonl` where Windows gives `x\c.jsonl` (compare with `Paths.get("x/c.jsonl")`)
- [ ] Omar: final replay into the main `starstorm` database, for the report and the web app. Its Kafka still holds live events of 9 Dec 2026, which would move the watermarks past the replay, so start with `docker compose --profile pipeline down -v` (this also deletes the Bloom `eval_runs`; the final accuracy run writes them again). Then baselines, the pipeline, and once the explainer has no alerts waiting `batch-insights` and `InsightCharts`
- [ ] Omar, after the 12 March replay with all experiments in: `docker compose --profile batch run --rm batch-eval`, then `sbt "batch/runMain starstorm.batch.eval.EvalCharts"`; check US5 scenario 1 (3+ settings per structure) and put the charts in the report
  - LSH is not in `batch-eval`: it has its own entry point, and only running it fills the `lsh` `eval_runs` records the Accuracy page shows. Before `EvalCharts`, against the same MongoDB: `sbt --java-home "$J21" "batch/runMain starstorm.batch.eval.LshExperiment --date=2025-03-12 --repeats=3"` (JDK 21; it needs the corpus and embedding files under `data/eval/lsh/` and about 8 GB, see `documents/search-evaluation.md`)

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
- 2026-12-07: Embedding model pinned to Hugging Face commit `1110a243fdf4706b3f48f1d95db1a4f5529b4d41` (files checked by SHA-256). Texts are cut at 256 tokens (sentence-transformers' `max_seq_length`), not the 128 in `tokenizer.json`; the future Python API must do the same and read the hyperplanes from `lsh_config`.
- 2026-12-07: A fetched repo with no README but a description is embedded from the description (`textSource = description`). A description-only repo that becomes `not_found` keeps its embedding. READMEs are embedded as is; cleaning them waits for the search accuracy runs.
- 2026-12-07: READMEs over 15 MiB (UTF-8) are not stored or truncated: `RepoEnricher` throws `ReadmeTooLarge` before any write. At integration, the enricher treats such a repo as having no README (description embedded if present, otherwise no new embedding).
- 2026-12-08: Baselines count attention with Q1's own code (`EventStream.clean`, `WindowCounts.repoWindows`) on a static Dataset read from the raw GH Archive files, so a baseline and the window Q2 compares it with follow the same rules. This is why `batch` depends on `streaming`.
- 2026-12-08: The baseline stddev is the population one (÷ N, not N − 1): the windows are all windows of the 2 days, not a sample. Mean and variance come from exact Long sums; only the last division is in Double.
- 2026-12-08: `windows` = hour files read × 12. A missing hour file is logged and left out of the baseline (unknown, not quiet); with no files at all the job stops.
- 2026-12-08: The baselines job takes the processed day from its first argument, else `replay.date` (replay) or today in UTC (live), and reads the 2 days before it from `replay.dataDir`. A rerun deletes every baseline the run didn't write (older `computedAt`). Scheduling the nightly live run and fetching the last 2 days' files go with STA-12.
- 2026-12-08: Q2 keeps one state per repo with an open alert (`flatMapGroupsWithState`, event-time timeout). A repo usually sends no row for a quiet window, so an alert is closed when the watermark passes the end of its 3rd quiet window (`lastSpikeEnd` + 15 min), or earlier by a quiet row that ends there. `end` = end of the last spiking window; the closing change carries the end of the 3rd quiet window as `windowEnd`.
- 2026-12-08: Q2 watermark is 20 minutes on `windowEnd`: a row older than that (a window Q1 sends again after a crash) is dropped, and a window at or before the last one processed for the repo is skipped, so repeated `repo-windows` rows change nothing. Q2 reads Kafka without `maxOffsetsPerTrigger`, so one partition can't run ahead of another and push the watermark past rows not read yet.
- 2026-12-08: Baselines are loaded once from MongoDB `baselines` when Q2 starts and broadcast; with no baselines the job stops and says to run the batch first. The fixed rule doesn't read them.
- 2026-12-08: `alerts` is written with `$set` (MongoDB connector operationType `update`, upsert), the latest change per alert per batch, so the explainer's `category`, `reason` and `explainedAt` survive Q2's updates. Q2 also sends each opened alert to `repos-to-enrich` with reason `alert`. `trend-alerts` and `repos-to-enrich` are at-least-once, like Q1's outputs.

- 2026-12-08: Accuracy runs (F8) plug in through one trait, `Experiment` (`batch/eval`): a structure name, 3+ parameter settings, `exact(ctx)`, `approx(ctx, params)` and `score(approx, exact)`. `EvalRunner` does the rest: the exact side once per experiment (so every row of a structure has the same exact cost), the approximate side once per setting, one `eval_runs` document per setting, written as soon as it is ready. An experiment that fails is logged and skipped, the others still run, and the job ends with an error naming the failures.
- 2026-12-08: The metric is fixed by the structure (`Experiment.MetricOf`, as in contracts.md); an experiment can't choose it. Errors come from shared functions (`Errors`) so they mean the same for all five: a per-item error (window, account, query) is summarised by `Score.ofMean`: `error` = mean, `extraMetrics` = p50, p95, max (nearest rank) and n.
- 2026-12-08: `top10_overlap` counts ties: when several repos share the exact 10th count, an approximate pick with at least that count is right (more than one top 10 is correct). Without ties it is |approx ∩ exact|, as in contracts.md.
- 2026-12-08: Time = median of 3 runs per side (`--repeats`), after a GC, with the day's events already read and cached (4.6M cleaned events, 55 s, counted in no side). Memory is whatever the experiment measures (`Memory.estimate` = Spark's `SizeEstimator`, or a formula) and is worked out after the clock stops, so measuring it never counts as time.
- 2026-12-08: Experiments read `EvalContext.events`: the processed day's events (`--date`, default `replay.date`) from the raw GH Archive files, filtered to that day and cleaned with Q1's own `EventStream.clean`. Read from the files, not from Kafka or MongoDB, so a rerun needs no replay.
- 2026-12-08: Charts: `EvalCharts` reads `eval_runs` and writes one SVG per structure (error against memory on a log scale, the exact answer as a grey point) and `accuracy.md` (every run as a table) into `data/accuracy/` (gitignored; `--out` to change). Plain JVM, no Spark, no new library.
- 2026-12-09: Q3 drops every event that isn't a star or fork before cleaning, so its duplicate check keeps less state. Its watermark therefore moves only with stars and forks, which arrive every few seconds. A repo is requested once per 1-hour window it reaches 10 in, so up to 12 times an hour while it stays busy; the enricher fetches it once. Alerted repos come from Q2 (reason `alert`), not Q3.
- 2026-12-09: Q3 uses the existing settings `attention.windowMinutes`, `attention.slideMinutes` and `attention.enrichThreshold`. STA-17 calls the threshold `starstorm.enrich.min`; it is the same value, 10.
- 2026-12-09: Spark tests in `streaming` get a 3-minute munit timeout (`SparkSuite`), since the streaming ones take 31–44 s on Windows.
- 2026-12-09: Q1's distinct users are a third query, `q1-window-users`, because they group by window only, not by (repo, window). It writes `windows` with `$set` like `WindowsSink`, on the same `_id`, so neither overwrites the other's fields. The exact side is `size(collect_set(actor))`: `countDistinct` isn't allowed in a streaming aggregation.
- 2026-12-09: New setting `streaming.distinctUsersRsd` = 0.02 in `conf/application.conf` (shared, proposed to Omar in the PR), with a check in `ConfigLoader` and a row in contracts.md.
- 2026-12-09: The top 10s are computed in `WindowsSink` from the micro-batch's final (repo, window) rows, as STA-16 says: each repo's attention (stars + 2 × forks, distinct users) goes into the sketch, then the heap. Equal attention is ranked by repo name and repos are fed in name order, with sketch seed 42, so a rerun gives the same lists. `top10Approx` carries the sketch's estimate, never below the true attention.
- 2026-12-09: New settings `streaming.top10Epsilon` = 0.001 and `streaming.top10Delta` = 0.01 in `conf/application.conf` (shared, proposed to Omar in the PR), with checks in `ConfigLoader`, next to `streaming.distinctUsersRsd` in contracts.md.
- 2026-12-09: Star farms (STA-19) are counted per 5-minute window: one Count-Min Sketch per window (width 2,719, depth 5, fixed seed), and an account's stars in the last hour are the sum of its estimates in the window's sketch and the 11 before it. Never below the true count. A star is one (repo, account, window), so starring again or a repeated event counts once. "Last hour" is the hour ending at the end of the window in which the account starred the alert's repo, so the result doesn't depend on when stars arrive.
- 2026-12-09: Q2 keeps one state for the whole job instead of one per repo (`flatMapGroupsWithState` on a single key): the star-farm check needs every account's stars across all repos, and Spark can't put a second stateful step before Q2's. The state holds the open alerts, the sketches of the last hour and the (repo, account) stars of windows Q2 may still receive; both are pruned by the watermark. A day is about 270k windows and a few hundred thousand stars, so one task keeps up.
- 2026-12-09: Q2 reads `github-events` for the stars (WatchEvents, bots dropped), with no `maxOffsetsPerTrigger`: a window is checked against the stars read so far, so stars must never fall behind the windows (Q1 holds each window ~20 minutes, so they are ahead). Stars don't move Q2's watermark; only windows do, as before.
- 2026-12-09: An alert counts the distinct stargazers of each of its windows while it is open (spiking and quiet ones), and how many of them were star farms in that window's hour. `starFarmShare` = farm stars / stars (0 with no stars); `suspicious` = share > 0.5, recomputed with every window. `AlertChange` is unchanged (contract): the share only goes to `alerts`, through an internal `AlertUpdate` row.
- 2026-12-09: Live mode (STA-12) sends each GH Archive hour all at once, in event-time order, as soon as it is published, with no pacing: the hour is complete, so there is nothing to wait for. GH Archive publishes hour H at H+1:05:03–04 UTC (13 files of 8–9 Dec checked by their `Last-Modified`), so results run about an hour behind. The last 2–3 windows of an hour close when the next hour arrives.
- 2026-12-09: Live status: `nextFileExpectedAt` = end of the next hour + 5 minutes; `delayed` = 30 minutes past that (R13). A missing file is asked for every 60 s and the status is rewritten each time. An hour is skipped (and logged) only once a later hour is published; a merely late one is waited for. No new settings: hour files go to `replay.dataDir`, where the baselines batch reads them.
- 2026-12-09: A restarted live producer reads `status.lastFile` and goes on with the next hour, if that is less than 24 hours old; otherwise it starts with the hour that ended most recently. An hour cut short by a crash is sent again whole; Q1's `dropDuplicatesWithinWatermark("id")` drops the repeats.
- 2026-12-09: Nightly live baselines run from `scripts/live-baselines.sh` on the host (once at start, then 00:30 UTC), which then restarts `q2-alerts`: Q2 loads baselines only at start (8 Dec decision), and a restart from its checkpoint is safe (FR-016). No change in Q2.
- 2026-12-09: Going from live back to replay needs `docker compose --profile pipeline down -v`: the streaming jobs' watermarks would be in 2026 and drop every 2025 event. Replay → live needs no reset. Switching is still one setting (SC-007).
- 2026-12-10: The enricher's check is the Bloom filter by default (`enrich.checker = bloom`, n = 50,000, p = 1%); `exact` stays available. Only GitHub-fetched repos go in (`fetched`, `not_found`), not description-only ones. At startup it is rebuilt from `repos` by `EnrichedRepos.load` in `common`, so `common` now depends on the MongoDB driver and on `spark-sketch`.
- 2026-12-10: The Bloom accuracy runs fill the filter to its design load with real names (the day's first 50,000 repos by first event) and ask about every repo of the day, varying p at n = 50,000. At the real load (under 1,000 fetched repos a day) the rate would be about 0 and show nothing.
- 2026-12-10: A renamed repo is `not_found`: the enricher doesn't follow GitHub's redirect from the old name (ERD §4, the `EnrichStatus.NotFound` comment), so no data is stored under a stale name. Repos GitHub blocked count as not found too, but only on GitHub's clear answer: 451, or a 403 saying "Repository access blocked" / carrying a `block` object. Any other 403 (e.g. a token without access) is treated as GitHub unavailable and retried, so a repo is never marked missing because of a token problem.
- 2026-12-10: A GitHub rate limit is reported only in the enricher's log (WARN with the reset time when it pauses, INFO when it resumes); no new field or collection.
- 2026-12-10: The enricher never skips a message because GitHub is down: network errors, 5xx and unexplained 403s are retried on the same message (2 s doubling to 5 min, ERROR in the log from the 5th failure), and its offset isn't committed until it is done. The cost: a repo GitHub answers with 5xx forever would hold the queue (visible in the log). It only skips messages that can never succeed (bad JSON, unknown reason, malformed name, another 4xx, the model failing on the text).
- 2026-12-10: Enricher consumer: 10 messages per poll, `max.poll.interval.ms` = 30 min, and GitHub waits keep polling with the partitions paused (`KafkaPollingSleeper`), so neither a rate-limit reset nor a long outage gets the enricher dropped from its group.
- 2026-12-10: Accuracy tool: `Experiment.prepare` is run once before the exact side and not timed, for work both sides share but that belongs to neither (Bloom: collecting the day's 903k repo names from Spark, about 30 s). Its result is kept with `EvalContext.memo`. The other experiments don't use it and still time their Spark job on both sides.

- 2026-12-11: The explainer keeps a list of alerts without an explanation: all of them from `alerts` at startup and every 5 minutes, plus each alert Q2 opens on `trend-alerts`. Offsets are committed as soon as an alert is on the list; a restart rebuilds the list from `alerts`. It writes only `category`, `reason` and `explainedAt` (, no upsert).
- 2026-12-11: The LLM reads the README (first 4,000 characters), else the description, with the repo name and topics. An alert waits while its repo isn't fetched yet (the README is coming: Q2 asked for it); after 30 minutes it goes ahead with the description if there is one. A repo fetched or `not_found` with neither text keeps its alert without a reason.
- 2026-12-11: A failed call (down, rate limit, bad key, a rejected request) pauses all calls (Groq's `retry-after`, else 10 s doubling to 10 min) and drops nothing, so reasons appear when the LLM is back (US3 scenario 4). An answer off the list is asked again after 1 minute, at most 3 times. One call per repo per run; at least 2 s between calls (free tier).
- 2026-12-11: Groq model `qwen/qwen3.8-27b` (set in `.env` as `STARSTORM_LLM_MODEL`; `conf/application.conf` stays `noop` with no model). Temperature 0, JSON mode; the category is checked against the 6 ids, and only the first sentence of the reason is kept. Remaa's key, in her `.env` only. Omar to confirm (ERD §10).
- 2026-12-12: The insights cover a whole UTC day, so a rerun replaces the day's documents: run the job after the replay and again once the explainer has finished. In live mode the day is the one it was 2 hours ago, so the 01:10 run completes the day before.
- 2026-12-12: A trend is one alert (decision of 1 Dec), so a repo that alerts four times has four trends; alerts still active at the end of the day are left out of the durations.
- 2026-12-12: Trending means GitHub's main page (all languages, "today"). The language pages would add about 780 repos with one snapshot a day and one or two matches. Snapshots start the day before, so a repo already trending then is marked `alreadyTrending` and gets no lead time.

## Open questions

- ERD R6 says the enricher confirms with `repos.readme_status`; the field is `enrichStatus` (contracts.md, `EnrichedRepos.Enriched`). The enricher uses `enrichStatus`. Omar: fix the ERD wording?

- Star-farm threshold (STA-19, `starFarm.minStarsPerHour`, Omar's `conf/application.conf`): at 50 stars/hour nothing on 12 March is suspicious, although the cheat and executor campaigns are clear at 10 (19 of the top 20). The accounts behind them give 10-49 stars an hour. Proposal: tune on 10-11 March (`AlertsReplayCheck 2025-03-11 --min-stars=N`) and lower it, probably to 10-20, and consider requiring a few stars per alert (e.g. at least 5) before the badge can show, so one star can't make an alert 100% suspicious (the lean4 case). Team to decide.

- Live feed is too thin for alerts (STA-12). On 7–9 Dec GH Archive had about 4,000 events an hour (195,925 in 49 hour files), with about 176 stars and 35 forks an hour across all repos, not the ~15,000 events ERD §2 gives. In 2 live hours the busiest repo reached attention 2 in a 5-minute window, so under `spike.minScore = 10` no alert opens (US8 scenario 1 says windows, top 10 and alerts appear). Options: keep the thresholds and show alerts only in the replay; or a lower live floor for the demo (would need a separate setting, since the replay is tuned at 10). Team to decide. ERD §2's figure should be updated either way.

- LSH scaling test (STA-13): only about 2,756 new repos per hour carry a description in 2025-03-12-15, not ~10k as ERD §7 assumes. The 20k and 100k points need more replayed hours than planned (a full day gives about 66k), or other hours. Reem to decide. Measured on 12 March: 49,990 new repos with a description in the whole day, after dropping bots and duplicates (STA-8).
  - Decided 2026-12-11 (Reem): the corpus is Q1's description-only requests of 10–12 March (145,588 repos, last request per repo), sampled stratified by day; 20k ⊂ 100k. Result: production 16 × 8 reaches recall@10 0.64 (20k) and 0.73 (100k), below 0.8; a layout change (e.g. 21 × 6) is for the team to decide. Details and limitations in `documents/search-evaluation.md`.
  - 2026-12-12 (evaluation only, approved by Omar): 21 bands × 6 bits on the first 126 production hyperplanes reaches recall@10 0.894 (20k) and 0.940 (100k), but compares 38 % of the corpus per query (16 × 8: 10.6 %), so it is only about 2× faster than exact search. Production stays at 16 × 8 until the team decides; adopting 21 × 6 needs a new `lsh_config`, recomputed `lshBands` and the same change in the Python API. Run with `LshCandidateExperiment`.
