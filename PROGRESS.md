# Progress

Last updated: 2026-12-01 by Omar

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

## Next

- [ ] Set `dev` as the default branch and protect `main` and `dev` on GitHub
- [ ] Invite Ahmed, Reem and Ramaa to the org; add `CODEOWNERS` with their GitHub usernames
- [ ] STA-5: write the contracts (`documents/contracts.md` and `modules/common/model`)
- [ ] STA-6: `build.sbt` with the 6 modules, and `docker-compose.yml` (Kafka, MongoDB)

## Decisions

- 2026-12-01: Spike rule is score ≥ max(data-derived floor, 5 × baseline).
- 2026-12-01: A trend ends when its alert closes.
- 2026-12-01: HyperLogLog target is mean error ≤ 2%, p95 ≤ 4%.
- 2026-12-01: Topic-based insight is SHOULD.
- 2026-12-01: API and web app dropped from the current split; they will be a separate repo later.
- 2026-12-01: Branches: `dev` is default, `main` holds releases.

## Open questions

- How Q1 window counts reach Q2 alerts: a `repo-windows` Kafka topic (proposed) or Q2 inside Q1's `foreachBatch`. See ERD §6.5.
