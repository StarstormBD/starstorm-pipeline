# StarStorm: Team Split

Agreed with Omar on 2026-12-01 (updated: Bloom filter to Omar, embeddings and LSH to Reem). The work is split by pipeline stage (feature areas F1–F13), and the user stories in [`spec.md`](spec.md) are the acceptance checks for each area. The API and web app (F9) are out of this split for now; they will be built later with Claude, reading only from MongoDB.

## Who owns what

| Area | Owner | Features | Probabilistic structure |
|---|---|---|---|
| A. Ingestion and platform | Omar (12217955) | docker-compose, Kafka, MongoDB; shared event model and config (`common`); F1 replay producer; F13 live mode; stress test (10x and 50x); F7 day insights (Spark SQL); shared accuracy-run tool (F8); the `EnrichedRepos` check used by the enricher | Bloom filter (repo already enriched?) |
| B. Streaming counts | Ahmed (12220320) | F2 bot and duplicate filtering; 5-minute windows with watermark; F3 top 10; F5 1-hour attention score | HyperLogLog (distinct users per window), Count-Min Sketch (top 10) |
| C. Alerts | Remaa (12325356) | F7 baselines (Spark SQL); F4 alert episodes (open, update, close); F11 suspicious stars; F10 LLM explainer | Count-Min Sketch (star-farm accounts) |
| D. Enrichment and similarity | Reem (12116170) | F6 enricher (GitHub API, rate limit, README storage, not-found handling); embeddings; F12 similar repos and search | LSH (random hyperplanes over embeddings) |

Each owner picks their structure's parameters, justifies them, and runs its exact-vs-approximate comparison (error, memory, time, at least 3 settings) through Omar's shared accuracy-run tool. Everyone writes the report section for their own area and must be able to explain the whole design.

## Where areas meet

| Boundary | Contract | Agreed by |
|---|---|---|
| A → B | `github-events` topic: trimmed event JSON (id, type, repo, actor, created_at, description for CreateEvent) | Omar, Ahmed (day 1) |
| B → C | `repo_windows` and `windows` collections in MongoDB | Ahmed, Remaa |
| B → D | `repos-to-enrich` topic (repo name, reason: attention / alert / description-only) | Ahmed, Reem |
| C → D | alerted repos also published to `repos-to-enrich` | Remaa, Reem |
| A → D | the enricher calls Omar's `EnrichedRepos` (Bloom filter) through its constructor; Reem uses an exact set until Omar's is ready | Omar, Reem |
| C (batch) → C (stream) | `baselines` collection, loaded once as a broadcast table | Remaa |

## Order

1. **Day 1 (by 2 Dec):** Omar fixes the event format, topic names, MongoDB document shapes and the sbt modules, so nobody waits on anyone.
2. **By 5 Dec:** producer → Kafka → Ahmed's window counts → MongoDB working end to end (progress check, 6–10 Dec).
3. **5–12 Dec:** all areas in parallel. C and D test with fake messages until B's real output is ready.
4. **12–14 Dec:** accuracy runs, stress test, report, demo video. Submission Mon 14 Dec 23:59.
