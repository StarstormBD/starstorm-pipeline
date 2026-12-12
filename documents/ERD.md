# ERD-01 — StarStorm: GitHub Trend Radar

> **Markdown copy of ERD-01 v0.2.** Changes agreed on 1 Dec 2026 that are not yet written into the sections below:
> - Spike rule: score ≥ max(data-derived floor, 5 × baseline).
> - Trend duration ends when the alert closes (no longer "falls back to its baseline").
> - HyperLogLog target: mean error ≤ 2%, p95 ≤ 4%.
> - Topic-based insight ("which kinds of repos trend most") is SHOULD, not MUST.
> - The API and web app (F9) are out of the current split and will be built later in a separate repo.
> - Q1 to Q2 handoff (open decision in §6.5): a `repo-windows` Kafka topic; Q2 is its own streaming job. Message and document shapes are in [contracts.md](contracts.md).

|                       |                                                                                                                                     |
|-----------------------|-------------------------------------------------------------------------------------------------------------------------------------|
| **Document**          | ERD-01 · Engineering requirements and design                                                                                        |
| **Status**            | Draft for team review (v0.2). Not yet agreed.                                                                                       |
| **Related**           | Feature spec documents/spec.md (user stories, acceptance scenarios) and the team constitution v0.1.0 |
| **Course**            | Big Data Engineering (10672333), Fall 2026 · Dr. Hamed Abdelhaq · An-Najah National University                                      |
| **Team lead**         | Omar Khalili                                                                                                                        |
| **Created / updated** | 2026-11-26 / 2026-11-28                                                                                                             |
| **Key dates**         | Progress check: week of 6–10 Dec · Final submission: Mon 14 Dec 2026, 23:59                                                         |

## 1. Status of This Memo

> *What this memo is, how we use it, and who reviews it.*

This memo is the single agreed description of what StarStorm does and how we build it. All four members review it before implementation, and it changes whenever a decision does. **MUST** marks what the course requires or what the demo depends on, **SHOULD** what we plan to deliver, and **MAY** what we build only if time allows.

| **Member**                       | **Student ID** | **Review** |
|----------------------------------|----------------|------------|
| عمر عنان داود خليلي (Omar, lead) | 12217955       | Author     |
| احمد عصام نظام عيروط (Ahmad)     | 12220320       | Pending    |
| ريم فراس عوني أبو سنينة (Reem)   | 12116170       | Pending    |
| رماء يوسف فاروق صالح (Remaa)     | 12325356       | Pending    |

## 2. Context and Motivation

> *The question StarStorm answers, who it is for, why it needs big data tools, and what is in and out of scope.*

**The question.** Which GitHub repositories are suddenly gaining attention right now, and why? A maintainer wants to know early that their project is spreading. A developer or tech analyst wants to see what people adopt before it reaches the news, and whether the hype is real or bought with fake stars. An operator (a team member) starts the system and chooses live or replay, and the instructor evaluates the accuracy of each approximation.

**Why it is a big data problem.** In one hour of March 2025, GitHub produced about 283,000 public events touching more than 100,000 repositories and 83,000 users. The pipeline itself is exact. Only four questions would need memory that grows with traffic if answered exactly (distinct users, busiest repos and accounts, repos already fetched, similar READMEs); for those we use probabilistic data structures with a measured error (§7).

**Data sources.** StarStorm's source of truth is the **live GH Archive feed**: a new hourly file of all public GitHub events, published minutes after each hour ends, so the system runs about an hour behind real time. To **stress-test and evaluate** the pipeline we replay **12 March 2025** through the same producer and pipeline, with **10–11 March** for its baselines. The reason is volume: in late 2025 GitHub cut its public feed, so a 2026 hour has about 15,000 events (17x fewer than March 2025) with slimmer payloads, and on 23 Nov 2026 only 6 repos got 20 or more stars all day. The 2025 data gives the load a stress test needs and many known spikes to check alerts against.

**Scope.** v1 (MUST): live ingestion and the 2025 test replay, streaming windows, top-10, spike alerts, attention score, README enrichment, batch insights, accuracy evaluation, and the API with its web app. Planned (SHOULD): LLM explanations, the suspicious-stars badge and semantic search over READMEs. Stretch (MAY): trend lifecycle chart, languages heatmap, new-repo radar.

**Non-goals.** Predicting future stars; latency below the one-hour GH Archive publishing cycle; letting the LLM decide alerts (alerts are rule-based); user accounts or login on the web app; cloud deployment; automated unit and integration tests (may be added later).

## 3. Terminology

> *The terms we use with one fixed meaning throughout the memo, the code and the report.*

| **Term**              | **Definition**                                                                                                                                                                                                                  |
|-----------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Event                 | One GH Archive record (star, fork, push, PR…) with its original created_at time.                                                                                                                                                |
| Window                | A 5-minute event-time interval. Results for a window are final once the watermark passes its end.                                                                                                                               |
| Watermark             | How late an event may arrive and still be counted: 10 minutes of event time.                                                                                                                                                    |
| Baseline              | A repo's normal attention per 5 minutes, computed by batch from the 2 previous days (10–11 March in the test replay).                                                                                                           |
| Attention score       | Stars + 2 × forks from distinct non-bot users. Clone counts are not public, so forks are the copy signal. Raw event counts are not used: the 6 busiest repos in our sample hour had thousands of pushes and zero stars.         |
| Spike                 | A window whose attention score meets the active spike rule: at least 5x the repo's baseline and at least 10 (or at least 10 when the repo has no baseline); or at least 20 under the fixed rule.                                |
| Alert (spike episode) | One alert per spike episode: opened by the first spiking window, updated in place while the repo keeps spiking, and closed after 3 consecutive non-spiking windows (15 minutes of event time). A later spike opens a new alert. |
| Star-farm account     | An account that starred 50 or more repos within one hour of event time (a setting, tuned on 10–11 March; up to 122 in one hour in our sample).                                                                                  |
| Enrichment            | Fetching a repo's README, description and topics from the GitHub API, once per repo, and embedding the README.                                                                                                                  |
| Searchable repo       | A repo with an embedding: from its README once enriched, or from the description in its creation event (no API call). Live 2026 events carry no descriptions, so live search covers enriched repos only.                        |
| Live mode             | The production setting: the producer reads each new GH Archive hourly file as soon as it is published.                                                                                                                          |
| Test replay           | Replaying 12 March 2025 at 1x–50x (50x replays an hour in 72 seconds) to stress-test and evaluate the pipeline.                                                                                                                 |

## 4. Requirements

> *What the system must do (functional), how well it must do it (non-functional), and the limits we work within.*

### 4.1 Functional

- **R1 (F1).** The producer MUST read either the live GH Archive feed or the 2025 test replay (at 1x–50x), and publish each event as trimmed JSON to github-events, keyed by repo, in event-time order with its original timestamp. Source and speed MUST be set only in the pipeline config (application.conf, or an environment override) before start; the web app MUST NOT change them.

- **R2 (F2).** Streaming MUST drop bot accounts (login ending in \[bot\]) and duplicate event IDs, then compute per 5-minute window with a 10-minute watermark: events per type, stars and forks per repo (repo_windows), and one distinct-active-users count for the whole window across all repos (HyperLogLog, in windows).

- **R3 (F3).** Streaming MUST rank the top-10 repos per window by attention score, using a Count-Min Sketch and a top-k heap, and record the exact top-10 for comparison.

- **R4 (F4).** Streaming MUST open an alert when a repo spikes (§3), keep one alert per spike episode updated in place (latest score, peak score, duration so far), and close it after 3 consecutive non-spiking windows. Alerts go to trend-alerts and alerts. The rule MUST sit behind a SpikeRule interface, so the baseline rule can be swapped for a fixed threshold through config (§6.4). Thresholds and the closing count are settings, tuned on 10–11 March.

- **R5 (F5).** Streaming MUST compute each repo's attention score over a 1-hour window sliding every 5 minutes and publish repos scoring 10 or more to repos-to-enrich (Q3; about 104 repos in our sample hour). Q2 publishes newly alerted repos there, and Q1 publishes new repos whose creation event has a description.

- **R6 (F6).** The enricher MUST fetch each repo once (Bloom filter, then repos.readme_status), respect the GitHub rate limit, and record repos that no longer exist as not_found.

- **R7 (F7).** Spark SQL batch MUST compute baselines and the insights: peak hours by event type, trend duration (first alert until the repo falls back to its baseline), which kinds of repos trend most, and how early we alert compared with GitHub Trending.

- **R8 (F8).** Each probabilistic structure MUST be compared with the exact result for error, memory and time, at 3 or more parameter settings, and the results stored in eval_runs.

- **R9 (F9).** A FastAPI service MUST expose the results read-only over REST and push new alerts live (Server-Sent Events). A React web app MUST have six pages: Rising now (top-10 plus a distinct-users line chart), Alerts (newest first, active on top, filters for status, suspicious only and category), Repo detail, Insights, Accuracy and Search. Every page MUST show a read-only badge with the source, replay speed and GitHub time reached, or "Live, about 1 h behind".

- **R10 (F10).** The LLM explainer SHOULD give each alert one category from a fixed list (AI agent, MCP server or Claude skill, dev tool, security, learning resource, other) and a one-sentence reason, from the README. A failed call MUST NOT block alerts.

- **R11 (F11).** An alert SHOULD carry a suspicious badge when more than half of its episode's stars so far come from star-farm accounts, re-checked each window while active (Count-Min Sketch on stars per account).

- **R12 (F12).** Every enriched repo (by README) and every new repo whose creation event has a description (by that description, with no API call) SHOULD become searchable: a 384-d embedding stored in repos with its LSH band keys (§7). When a description-only repo is enriched, its text switches to the README. /search SHOULD embed the query, fetch only repos sharing a band key (indexed), re-rank them by exact cosine and return the top-10, each marked "README" or "description only". The same lookup SHOULD list up to 10 similar repos on each repo page.

- **R13 (F13).** Live mode MUST run the same pipeline unchanged on the current GH Archive feed, with baselines recomputed daily from the previous 2 days. Between files the app MUST show the last completed results with "last updated" and "next file expected" times; after 30 minutes late it MUST show "GH Archive file delayed". The producer retries, and an hour that never arrives is logged and left empty without blocking later hours. A GitHub Events API poller MAY be added later.

### 4.2 Non-functional

- **N1 Throughput (test replay).** Sustain 10x (about 800 events/s) on an 8 GB laptop and 50x (about 4,000 events/s) on a 16 GB laptop. Live mode needs only about 4 events/s.

- **N2 Freshness.** A window's results reach MongoDB, and alerts reach the browser, within 30 seconds of the watermark passing the window's end.

- **N3 Recovery.** Any component can restart without losing or double-counting events: Spark resumes from its checkpoint, and the API and web app reload their state from MongoDB.

- **N4 Accuracy targets.** Count-Min top-10 overlap with exact ≥ 9/10; HyperLogLog error ≤ 2%; Bloom false-positive rate ≤ 1%; LSH recall@10 ≥ 0.8.

- **N5 Reproducible.** docker compose up plus the commands in the repo README run everything; a script downloads the data.

- **N6 Pluggable design.** The event source, spike rule, GitHub client and LLM client are interfaces injected through constructors, chosen in one config file, so swapping one needs no change to the queries.

### 4.3 Constraints

- **Laptops only.** Kafka, Spark and MongoDB run in Docker on our own machines, so the stream is one day (about 6M events, 3.5 GB compressed) and the full download is about 10 GB, done once and shared.

- **GitHub API.** 5,000 calls per hour per token (2 calls per repo). At 50x the enricher falls behind on purpose: Kafka queues the work, and up to 4 team tokens can be used.

- **READMEs are fetched today, not as of March 2025.** This affects only the test replay, not live mode; we report the share of not_found repos.

- **Secrets.** Tokens and API keys live only in an untracked .env file, because the repository must be public.

- **Languages.** The whole pipeline (producer, Spark jobs, enricher, LLM explainer) is written in Scala. Python is allowed only in the api service, which only reads MongoDB.

- **AI use** (the LLM feature and any assistant use) is acknowledged in the report, as the course requires.

### 4.4 Edge cases

- **Quiet window:** no stars or forks keeps the last completed top-10 with a "no activity" note; fewer than 10 active repos shows only those.

- **Rate limit reached:** enrichment pauses until the reset; counts and alerts continue, and READMEs arrive late.

- **Renamed or deleted repo:** marked not_found and counted in the reported share. **No README:** the page says so; the repo stays searchable by its description if it has one, and the LLM uses the description.

## 5. Alternatives and Decisions

> *The main choices we made, what we rejected and why, and the final tech stack.*

| **Decision**       | **Chosen**                                                                                 | **Rejected**                                                      | **Why**                                                                                                                                                  |
|--------------------|--------------------------------------------------------------------------------------------|-------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| Data               | Live GH Archive as source of truth; 12 Mar 2025 replay for stress tests and evaluation     | Live data only                                                    | The live feed is too thin to stress-test or evaluate; 2025 gives volume and known spikes                                                                 |
| Data volume        | 1 day streamed + 2 days batch                                                              | A full week                                                       | 10 GB instead of about 25 GB; enough spikes                                                                                                              |
| Enrichment trigger | Attention score ≥ 10 per hour, or alert                                                    | Raw event count                                                   | Raw counts rank push spam first                                                                                                                          |
| Language           | Scala for the whole pipeline; Python only for the read-only api                            | Python everywhere (PySpark)                                       | Spark's native API, typed events and Spark's sketch library; Python stays where it adds value                                                            |
| Structures         | Spark built-ins: HyperLogLog++, util.sketch Count-Min and Bloom; own random-hyperplane LSH | Own code for all                                                  | Ready-made code with tunable parameters. LSH is ours because Scala and the Python API must produce identical signatures from the same stored hyperplanes |
| Spike rule         | A SpikeRule interface with two implementations, chosen by config                           | Rule hard-coded in the query                                      | Switching from baselines to fixed numbers is a config change, not a code change                                                                          |
| Web UI             | FastAPI service + React app                                                                | Streamlit; several backend microservices                          | Search needs a backend; live alerts via SSE. One read-only API is enough at our scale                                                                    |
| LLM                | Groq API (a hosted open model such as Llama)                                               | Anthropic API; local model                                        | Free tier and fast; OpenAI-compatible API, so the LlmClient can be swapped                                                                               |
| Search             | Embeddings and LSH band keys in MongoDB; LSH finds candidates, exact cosine re-ranks them  | Exact cosine over all repos; vector database; Atlas Vector Search | Query cost depends on the candidates, not the total number of repos; no extra service; keeps the course technique visible                                |

| **Layer**  | **Choice**                                                                                                                                                            |
|------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Pipeline   | Scala 2.12 + sbt (producer, Spark jobs, enricher, LLM explainer)                                                                                                      |
| API        | Python 3.11 + FastAPI, read-only over MongoDB (pymongo)                                                                                                               |
| Broker     | Apache Kafka 3.x (KRaft, single broker in Docker)                                                                                                                     |
| Processing | Spark 3.5 Structured Streaming + Spark SQL, spark-sql-kafka connector                                                                                                 |
| Storage    | MongoDB 7, written from Scala foreachBatch with upserts (MongoDB Spark Connector)                                                                                     |
| Enrichment | Scala service (sttp HTTP client), GitHub REST API (/repos/{owner}/{repo}/readme)                                                                                      |
| AI         | Groq API over HTTP (OpenAI-compatible); all-MiniLM-L6-v2 (384-d) as one ONNX model, run by DJL in Scala for READMEs and by ONNX Runtime in the API for search queries |
| Serving    | FastAPI (REST + Server-Sent Events); React + Vite + Recharts                                                                                                          |
| Infra      | docker-compose (every component in its own container)                                                                                                                 |

## 6. Architecture

> *How data moves from the source to the screen: the components, the Kafka topics, the MongoDB collections and the serving layer.*

### 6.1 Data flow

- **Baselines first.** Before streaming starts, a Spark SQL batch job reads the 2 previous days (10–11 March in the test replay; the last 2 days, nightly, in live mode) keeps stars and forks from non-bot users, and stores each repo's average attention per 5 minutes and its usual spread in baselines, which Q2 loads once. A fixed threshold would alert on always-popular repos every hour (build-your-own-x got 49 stars in our sample hour) and miss small repos taking off; comparing each repo with its own earlier days fixes both. Only days before the streamed day are used, so a spike never raises its own baseline.

- **Ingest** (Figure 1). The producer reads GH Archive files hour by hour, trims each event to the fields we use, and publishes it to github-events (6 partitions, keyed by repo).

- **Q1 window counts** reads github-events, filters bots and duplicates, and writes per-repo counts to repo_windows and, per window, distinct users and the approximate and exact top-10 to windows. It also forwards new-repo creation events that carry a description to repos-to-enrich, marked description-only.

- **Q2 spike alerts** checks each window against the spike rule, opens, updates or closes alert episodes, adds the suspicious-stars check, and publishes changes to trend-alerts. It reads final per-repo window counts from the repo-windows topic and sends each newly alerted repo to repos-to-enrich.

- **Q3 attention score** publishes repos worth enriching to repos-to-enrich.

- **Workers.** The enricher fetches READMEs for qualifying repos and embeds them; description-only repos are embedded without a GitHub call. The LLM explainer labels alerts. Both consume their topics at their own pace and update repos and alerts.

- **Serving.** The api service only reads MongoDB: /top, /alerts, /repos/{name}, /insights, /eval, /search (LSH candidates, then cosine re-ranking), and /stream/alerts for live alerts. The web React app has six pages: Rising now, Alerts, Repo detail, Insights, Accuracy and Search.

**Failure paths.** Spark restarts from its checkpoint. If the enricher or LLM stops, Kafka keeps their queue and alerts still appear, without a reason until they catch up. A deleted repo is stored as not_found.

![StarStorm pipeline](images/pipeline_v0.3.png)

**Figure 1.** StarStorm pipeline. Every box is its own container; the services talk only through Kafka and MongoDB. Dashed source = test replay. Orange: the repo-windows topic (Q1 to Q2) and the three writers of repos-to-enrich (Q1 new repos, Q2 alerts, Q3 attention).

### 6.2 Streaming vs batch

**Streaming** answers what must be known now, while events keep arriving: the top-10, attention scores and alerts (Q1–Q3), with windows and a watermark to handle late events. **Batch** (Spark SQL) answers what needs a complete, fixed set of data: what is normal for each repo, what happened over the whole day, and how accurate our approximations were. The two share the same DataFrame code (spark.read instead of spark.readStream). Batch is not only for reports: the streaming alert rule depends on its baselines.

| **Batch job** | **Reads**                                          | **Writes** | **Runs**                                          | **Used by**               |
|---------------|----------------------------------------------------|------------|---------------------------------------------------|---------------------------|
| Baselines     | GH Archive files of the 2 previous days            | baselines  | once before the test replay; nightly in live mode | Q2 spike rule             |
| Insights      | windows, repo_windows, alerts, repos               | insights   | after the test replay; hourly in live mode        | web Insights page, report |
| Accuracy runs | the streamed day's events, exact vs each structure | eval_runs  | after the test replay                             | web Accuracy page, §7     |

### 6.3 Data model (MongoDB)

| **Collection** | **One document per**    | **Main fields**                                                                                                                                                                           | **Written by**  |
|----------------|-------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------|
| windows        | 5-min window            | events per type, distinct users (approximate and exact), top-10 (approximate and exact)                                                                                                   | Q1              |
| repo_windows   | repo × 5-min window     | counts by type, stars, forks, attention score                                                                                                                                             | Q1              |
| repos          | repo (updated in place) | totals, first/last seen, peak score, enrichment status (pending, fetched, not found), README, description, topics, embedding (384 floats) and its text source, 16 LSH band keys (indexed) | Q1, enricher    |
| alerts         | spike episode           | repo, status (active or closed), start, end, duration, latest and peak score, baseline, rule used, suspicious flag, LLM category and reason                                               | Q2, LLM         |
| baselines      | repo                    | mean and spread of attention per 5 min                                                                                                                                                    | batch           |
| eval_runs      | experiment run          | structure, parameters, error, memory, time                                                                                                                                                | batch           |
| lsh_config     | one document            | random seed and the 128 hyperplanes, shared by enricher and API                                                                                                                           | enricher (once) |
| insights       | insight query run       | query name, time range, result rows                                                                                                                                                       | batch           |

### 6.4 Code design: pluggable components

All pipeline services are one sbt project in Scala with modules common (event model, config), producer, streaming, batch, enricher and explainer. Each part that may change is a trait, and the concrete class is chosen in one place from config and passed in through the constructor (constructor injection, no framework needed). Queries depend only on the trait.

| **Interface** | **Implementations**                                                                                                 | **Config key**                           |
|---------------|---------------------------------------------------------------------------------------------------------------------|------------------------------------------|
| EventSource   | GhArchiveLiveSource, ReplaySource(date, speed); later EventsApiSource                                               | starstorm.source, starstorm.replay.speed |
| SpikeRule     | BaselineRule(ratio = 5, min = 10): reads baselines. FixedThresholdRule(min = 20): hard numbers, no baselines needed | starstorm.spike.rule                     |
| GitHubClient  | RestGitHubClient (one or several tokens)                                                                            | starstorm.github                         |
| LlmClient     | GroqClient; NoopLlmClient (alerts without a reason)                                                                 | starstorm.llm                            |

A SpikeRule runs inside Spark tasks, so implementations must be serializable and must not hold open connections: BaselineRule receives the baselines as a broadcast table, not a database client.

### 6.5 Repository layout and ownership

The pipeline lives in one public repository, starstorm-pipeline, with packages named starstorm.\<module\>. Each member owns whole folders, so the four of us can work in parallel without editing the same files. Folders are marked with their owner below.

```text
starstorm-pipeline/
├── build.sbt, project/            Omar: all 6 modules and their dependencies, set on day 1
├── docker-compose.yml, docker/    Omar: one Dockerfile, module chosen by a build argument
├── conf/application.conf          the one config file, one section per area
├── .env.example                   GitHub tokens, Groq key (the real .env is gitignored)
├── scripts/                       download-data, create-topics, run-replay, stress-test
├── data/                          GH Archive files (gitignored)
├── documents/                     ERD, spec, constitution, team split, contracts
└── modules/
    ├── common/       Omar
    │   ├── model/        GhEvent, RepoWindow, RepoToEnrich, AlertChange (the contracts)
    │   ├── kafka/        Topics.scala
    │   ├── mongo/        Collections.scala
    │   ├── config/       StarStormConfig.scala
    │   ├── enrich/       EnrichedRepos trait, ExactEnrichedRepos, BloomEnrichedRepos
    │   └── lsh/          LshIndex: LSH band keys from the lsh_config hyperplanes (Reem)
    ├── producer/     Omar
    │   ├── source/       EventSource, ReplaySource, GhArchiveLiveSource
    │   └── Trim.scala, ProducerMain.scala
    ├── streaming/
    │   ├── windows/      Ahmed: bot/duplicate filter, 5-min counts, HLL, CMS top 10,
    │   │                 forwarding of description-only new repos (Q1)
    │   ├── attention/    Ahmed: 1-hour attention score to repos-to-enrich (Q3, F5)
    │   └── alerts/       Remaa: SpikeRule, BaselineRule, FixedThresholdRule,
    │                     alert episodes, star-farm CMS (Q2, F4, F11)
    ├── batch/
    │   ├── baselines/    Remaa (F7 baselines)
    │   ├── insights/     Omar (F7 insights)
    │   └── eval/         Omar: EvalRunner and eval_runs writer; one experiment file
    │                     per structure by its owner (F8)
    ├── enricher/     Reem: github/ (GitHubClient, RestGitHubClient), embed/,
    │                 lsh/ (LshConfigStore), similar/, EnricherMain (F6, F12)
    └── explainer/    Remaa: llm/ (LlmClient, GroqClient, NoopLlmClient),
                      ExplainerMain (F10)
```

**Rules that keep the work separate:**

- **Own folders only.** Each member writes only inside the folders they own. The shared files (build.sbt, common/, docker-compose.yml, conf/application.conf) belong to Omar; others change them through a pull request that Omar reviews. A CODEOWNERS file enforces this on GitHub.

- **Contracts frozen on day 1.** The message and document shapes in common/model (with documents/contracts.md) are fixed by 2 Dec. Members whose input is not ready yet (C and D) test with fake messages built from the same case classes.

- **Accuracy tool split by structure.** Omar writes the runner and the eval_runs writer; each structure's owner adds only their own experiment file: HLL and CMS top 10 (Ahmed), star-farm CMS (Remaa), Bloom filter (Omar), LSH (Reem).

- **Bloom filter in common.** EnrichedRepos sits in common/enrich so the enricher depends only on the trait. Reem uses ExactEnrichedRepos until Omar's BloomEnrichedRepos is ready, and the switch is a config change.

- **Open decision (Q1 to Q2 handoff).** A streaming query cannot read MongoDB as a stream, so Ahmed's window counts need another way to reach Remaa's alerts. Proposed: a small repo-windows Kafka topic, with Q2 as its own streaming job keeping each repo's alert episode as state. The alternative is running Q2 inside Q1's foreachBatch, which saves a topic but couples the two jobs.

## 7. Probabilistic Data Structures

> *Which structures we use, the problem each one solves, their parameters, and how we measure them against the exact result.*

| **Structure**            | **Problem it solves**                                                                                                  | **Parameters (initial)**                                                                                 | **Compared with**           |
|--------------------------|------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------|-----------------------------|
| HyperLogLog++            | Distinct active users per window without storing every login                                                           | approx_count_distinct, rsd 0.02                                                                          | exact countDistinct         |
| Count-Min Sketch + top-k | Top repos per window and stars per account, without a counter per repo or user                                         | CountMinSketch.create: ε = 0.001, δ = 0.01 → width 2,719, depth 5 (about 54 KB)                          | exact group-by counts       |
| Bloom filter             | Skip repos already enriched without storing the full list (and drop repeated events if the Events API poller is added) | BloomFilter.create: n = 50,000, p = 1% → 479k bits (about 59 KB), 7 hashes                               | exact hash set              |
| Random-hyperplane LSH    | Find READMEs similar to a query or a repo without comparing against every stored repo                                  | 128 random hyperplanes in 16 bands of 8 bits: a pair with cosine 0.8 shares a band about 94% of the time | exact cosine over all repos |

**How we measure.** Each structure runs over the 12 March test replay at several settings (for example CMS width 500–5,000, HLL rsd 0.01–0.05, LSH 4–12 bits per band). For each run we record error (relative error, top-10 overlap, false-positive rate or recall@10), memory and time against the exact computation, and plot error against memory. For LSH we also plot query time and recall@10 as the number of searchable repos grows, at 20k and 100k repos. One GitHub hour gives far fewer than the 20k needed (about 2,750 description-only new repos), so the LSH corpus comes from the GH Archive files of 10–12 March 2025 instead of the replay. It holds every description-only new repo Q1 would send in those three days (Q1's own bot, duplicate and description rules; the last request per repo), 145,588 repos. They are put in a deterministic order stratified by day (seed 20261211), and the 20k and 100k datasets are the first 20,000 and 100,000 rows, so 20k ⊂ 100k and both keep the three days in proportion. All are embedded from their descriptions (see `documents/search-evaluation.md`).

## 8. Verification

> *How we prove that the alerts, the badge, the search and the pipeline's throughput actually work.*

- **Spike alerts.** Compare with GitHub's own Trending page for 12–13 March 2025 (from a public daily archive, to confirm): share of trending repos we alerted on, and how many hours earlier. We also check the top-20 alerts by hand against known launches such as microsoft/typescript-go.

- **Suspicious badge.** Check 20 flagged spikes by hand, and against a published fake-star dataset (StarScout) if it covers the date.

- **Stress test.** Replay 12 March 2025 at 10x and 50x and record events per second and processing lag from Spark's progress metrics.

- **Search.** 20 written queries; judge the relevance of the top-5 results, and report LSH recall@10 and query time against exact cosine (§7).

## 9. Delivery Plan

> *The milestones up to the 14 December deadline. The work split will be added once the team agrees on it.*

| **Dates**      | **Milestone**                                                                                        |
|----------------|------------------------------------------------------------------------------------------------------|
| 26–29 Nov      | Spec agreed; team repo and docker-compose running on all 4 laptops; data downloaded and shared       |
| 30 Nov – 3 Dec | Producer → Kafka → Q1 → MongoDB; baselines batch                                                     |
| 4–6 Dec        | Q2 alerts, Q3 attention, enricher. Ready for the progress check (data flowing from Kafka into Spark) |
| 6–10 Dec       | Progress check in class. Structure evaluation, LLM explainer, suspicious badge, API and web app      |
| 11–12 Dec      | Semantic search, live-mode run on the current feed, full end-to-end run, numbers for the report      |
| 13–14 Dec      | Report (6–10 pages), demo video (≤ 5 min), repo README. Submit by Mon 14 Dec, 23:59                  |
| 13–24 Dec      | Presentation and live demo; every member presents                                                    |

## 10. Open Questions

> *Decisions still open, to settle as a team before or during implementation.*

- Which Groq model do we use, and who holds the API key?

- Thresholds (spike 5x and minimum 10, fixed rule 20, enrichment 10 per hour, star farm 50 per hour, closing after 3 quiet windows) are tuned on 10–11 March.

- Do a GitHub Trending archive and the StarScout data cover 12 March 2025?

- Which laptop has 16 GB of RAM for the 50x demo?
