# AGENTS.md

Instructions for AI coding agents (Claude Code, Codex, Copilot, Cursor and others) working in this repository.

## What this is

StarStorm is a GitHub Trend Radar: it finds GitHub repositories that are suddenly gaining attention and explains why. This repo, `starstorm-pipeline`, holds the Scala data pipeline:
GH Archive → producer → Kafka → Spark Structured Streaming + Spark SQL batch → MongoDB, plus an enricher (GitHub API, embeddings, LSH) and an LLM explainer. The API and web app are not in this repo.

Course project: Big Data Engineering (10672333), An-Najah National University, Fall 2026. Final submission Mon 14 Dec 2026, 23:59.

## Read first

All design documents are in [`documents/`](documents/README.md):

- [`documents/constitution.md`](documents/constitution.md): rules that override everything else.
- [`documents/ERD.md`](documents/ERD.md): requirements, architecture, topics, collections, interfaces. §6.5 is the folder layout.
- [`documents/spec.md`](documents/spec.md): user stories and acceptance scenarios (what "done" means).
- [`documents/team-split.md`](documents/team-split.md): who owns which folder.
- [`documents/course-brief.md`](documents/course-brief.md): the instructor's requirements and grading.

Current status, decisions and next steps: [`PROGRESS.md`](PROGRESS.md). Read it before starting work. Update it when you finish something or a decision changes.

## Rules

1. **Stay in your folder.** Each module folder has one owner (ERD §6.5, `documents/team-split.md`). Only change files in the folder of the person you are working for. Shared files (`build.sbt`, `project/`, `modules/common/`, `conf/`, `docker-compose.yml`, `docker/`) belong to Omar: propose changes, don't make them silently.
2. **Don't change contracts on your own.** Kafka message shapes and MongoDB document shapes live in `modules/common/.../model` and `documents/contracts.md`. Changing them breaks other members' code.
3. **Stack:** Scala 2.12, sbt, Spark 3.5 (Structured Streaming + SQL), Kafka 3.x (KRaft), MongoDB 7. Everything in this repo is Scala; no Python.
4. **Pluggable parts are traits** (`EventSource`, `SpikeRule`, `GitHubClient`, `LlmClient`, `EnrichedRepos`), chosen from `conf/application.conf` and passed in through constructors. Code that runs inside Spark tasks must be serializable and must not hold open connections.
5. **Event time, not arrival time.** Windows use each event's `created_at`.
6. **Exact pipeline, measured approximations.** Every probabilistic structure is compared with the exact result (error, memory, time).
7. **No secrets in git.** Tokens and keys go only in `.env` (gitignored). The repo is public.
8. **Branches:** `dev` is the default and integration branch; `main` holds releases. Work on `feature/<short-name>` off `dev` and open a PR into `dev`. Never push to `main` directly.
9. **Follow the current phase in PROGRESS.md.** During setup, don't write feature code unless asked.
10. Don't invent requirements. If the documents don't answer a question, ask, or add it to "Open questions" in PROGRESS.md.
