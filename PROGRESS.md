# Progress

Last updated: 2026-12-02 by Omar

**Current phase: Setup.** Repo, branches and documents first; no feature code yet.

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
| A. Ingestion and platform (Kafka, docker-compose, producer, live mode, insights, accuracy tool, Bloom filter) | Omar | Not started |
| B. Streaming counts (windows, HLL, CMS top 10, attention score) | Ahmed | Not started |
| C. Alerts (baselines, alert episodes, star-farm CMS, LLM explainer) | Ramaa | Not started |
| D. Enrichment and similarity (enricher, embeddings, LSH, similar repos) | Reem | Not started |

## Done

- 2026-12-01: Repo `StarstormBG/starstorm-pipeline` created, with `main` and `dev` branches.
- 2026-12-01: Folder structure from ERD §6.5 added.
- 2026-12-01: Design documents added to `documents/` as Markdown; AGENTS.md and this file added.
- 2026-12-02: STA-5 drafted on `feature/contracts`: [`documents/contracts.md`](documents/contracts.md), case classes in `modules/common`, and a minimal `build.sbt` (common only). Waiting for Ahmed, Ramaa and Reem to approve the PR.

## Next

- [ ] STA-5: Ahmed, Ramaa and Reem review and approve the contracts PR (see "For review" in contracts.md)
- [ ] Set `dev` as the default branch and protect `main` and `dev` on GitHub
- [ ] Invite Ahmed, Reem and Ramaa to the org; add `CODEOWNERS` with their GitHub usernames
- [ ] STA-6: extend `build.sbt` to the 6 modules, `conf/application.conf` and its loader, `docker-compose.yml` (Kafka, MongoDB), download script
- [ ] STA-6: once spark-sql is a dependency, check `Encoders.product[X].schema` for every case class in `common/model`
- [ ] STA-7: the producer must sort each hour by `created_at`; GH Archive files are not strictly in time order (1,766 lines out of order in 2025-03-12-15)

## Decisions

- 2026-12-01: Spike rule is score ≥ max(data-derived floor, 5 × baseline).
- 2026-12-01: A trend ends when its alert closes.
- 2026-12-01: HyperLogLog target is mean error ≤ 2%, p95 ≤ 4%.
- 2026-12-01: Topic-based insight is SHOULD.
- 2026-12-01: API and web app dropped from the current split; they will be a separate repo later.
- 2026-12-01: Branches: `dev` is default, `main` holds releases.
- 2026-12-01: Q1 window counts reach Q2 through a `repo-windows` Kafka topic; Q2 is its own streaming job (was the ERD §6.5 open decision).
- 2026-12-01: Field names are camelCase, the same in Scala, Kafka JSON and MongoDB.
## Open questions

- LSH scaling test (STA-13): only about 2,756 new repos per hour carry a description in 2025-03-12-15, not ~10k as ERD §7 assumes. The 20k and 100k points need more replayed hours than planned (a full day gives about 66k), or other hours. Reem to decide.
