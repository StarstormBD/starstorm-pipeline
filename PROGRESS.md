# Progress

Last updated: 2026-12-03 by Omar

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
| B. Streaming counts (windows, HLL, CMS top 10, attention score) | Ahmed | Not started |
| C. Alerts (baselines, alert episodes, star-farm CMS, LLM explainer) | Remaa | Not started |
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

## Next

- [ ] Ahmed, Remaa and Reem read [`documents/contracts.md`](documents/contracts.md) (their "For review" points) and reply on STA-5; any change → follow-up ticket
- [ ] Set `dev` as the default branch and protect `main` and `dev` on GitHub
- [ ] Invite Ahmed, Reem and Remaa to the org; add `CODEOWNERS` with their GitHub usernames
- [ ] Everyone: install JDK 17, sbt and Docker Desktop (at least 6 GB of memory); run README steps 1–3; copy `data/` from Omar instead of downloading
- [ ] Reem: add the embedding libraries (DJL / ONNX Runtime, tokenizer) to the `enricher` module through a PR on `build.sbt`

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

## Open questions

- LSH scaling test (STA-13): only about 2,756 new repos per hour carry a description in 2025-03-12-15, not ~10k as ERD §7 assumes. The 20k and 100k points need more replayed hours than planned (a full day gives about 66k), or other hours. Reem to decide.
