# Search evaluation: LSH accuracy and search precision (F12, STA-13)

Measured on 2026-12-11; re-run on 2026-12-12 through `LshExperiment`'s own entry point, with the day counts in `params`. Recall and candidate counts were identical in both runs; the timings below are from the re-run. Branch `feature/F12-similar-search`. Results are in `eval_runs` (structure `lsh`) of a local evaluation database, not the team database: 8 documents. 6 are the three registered layouts (32 × 4, 16 × 8 and 10 × 12) at 20k and 100k. The other 2 are the separate, evaluation-only 21 × 6 layout at the same two sizes (see "Alternative layout" below); 21 × 6 is not a production change.

## What is measured

1. **LSH recall@10.** This is the main result. For each query repo we compare two lists:
   - the top 10 that LSH returns, ranked by cosine over the LSH candidates only
   - the exact top 10, by cosine over every repo

   Recall@10 is the share of the exact top 10 that LSH also finds. The query repo is never counted as its own result.
2. **Precision@5 of free-text search**, judged by hand for 20 written queries at the production setting.

### Settings

All three layouts use the production hyperplanes: seed `embed.lshSeed` = 20261207, in production order.

| Layout | Hyperplanes | Note |
|---|---|---|
| 32 bands × 4 bits | 128 | |
| 16 bands × 8 bits | 128 | production |
| 10 bands × 12 bits | 120 | the first 120 of the 128 production planes |

With these layouts, a repo that is a candidate at 12 bits is always a candidate at 8 bits, and one at 8 bits is always a candidate at 4 bits. So for each query, recall can only go up from 12 to 8 to 4 bits. The tests check this directly.

### Sizes and queries

- **Sizes.** Each layout is run at n = 20,000 and n = 100,000 repos. The 20,000 repos are the first rows of the 100,000.
- **Main queries.** 1,000 repos drawn with seed 20261212 from the first 20,000 rows, so the same queries are used at both sizes.
- **Written queries.** The 20 written queries (`modules/batch/src/main/resources/lsh/search-queries.txt`) are scored separately as `recall_written`.

### Seeds

The evaluation uses three separate seeds:

| Seed | Value | What it decides | Where it is stored |
|---|---|---|---|
| LSH (production `embed.lshSeed`, `conf/application.conf`) | 20261207 | the 128 hyperplanes, the same ones the enricher stores in `lsh_config` | `extraMetrics.lsh_seed` |
| Corpus order (`LshCorpus.SampleSeed`) | 20261211 | the order of the corpus rows, and so which repos are in the 20k and 100k samples | corpus header `seed`; `params.seed` |
| Main queries (`LshExperiment.QuerySeed`) | 20261212 | which 1,000 of the first 20,000 repos are the main queries | `extraMetrics.query_seed` |

The `seed` param is the corpus seed, not the LSH seed. The hyperplanes come only from `embed.lshSeed`. On the 100,000 real embeddings, the evaluation's 16 × 8 band keys are identical to production's for every repo. The other two layouts use the first 128 (32 × 4) or first 120 (10 × 12) production hyperplanes.

### Params and checks

Each `eval_runs` document's `params` identify the dataset: `n`, the layout (`bitsPerBand`, `bands`, `planes`), `queries`, and the corpus (`corpus_from`, `corpus_to`, `seed`, and `days_2025-03-10`, `days_2025-03-11`, `days_2025-03-12`: the repos of each day among the first n rows).

| n | `days_2025-03-10` | `days_2025-03-11` | `days_2025-03-12` |
|---|---|---|---|
| 20,000 | 6,654 | 6,751 | 6,595 |
| 100,000 | 33,271 | 33,754 | 32,975 |

`EvalRunner` reads the settings before it opens any file, so these values are fixed in the code for each size. Every run checks the files against them and stops, writing nothing, if they differ:
- the corpus header's dates and seed must match `corpus_from`, `corpus_to` and `seed`
- the first n rows must hold exactly these day counts

### Timing and memory

- **Timing.**
  - The runner (`EvalRunner`'s code, through `LshExperiment`'s own entry point) runs everything 3 times and reports the median total time for all 1,020 queries.
  - Per-query latency comes from the 1,000 main queries: p50 and p95 are taken in each run, and the median of the three is reported.
  - All timings are JVM in-memory time. They do not include the MongoDB `lshBands` lookup that production makes.
- **Memory.**
  - exact = the vector table: vectors, norms and names
  - approx = the table plus the band-key index and hyperplanes
  - `index_bytes` is the band-key index alone

## Corpus

**Rule.** The corpus contains the `description_only` requests Q1 would send for 10–12 March 2025. It is built from all 72 hour files with Q1's own code: `GhArchive.read`, then `EventStream.clean` (removes bots, deduplicates event ids), then `WindowCounts.newRepoRequests`. Only `CreateEvent`s with ref type `repository` and a non-blank description are kept.

**One row per repo.** A repo keeps its last request, ordered by `at` descending, then by description descending. This matches the enricher: `storeDescriptionOnly` overwrites the description while the repo is not yet fetched.

**Sampling.** Each repo is placed in the stratum of the day of its last request. Rows are ordered by a seeded hash (seed 20261211), stratified by day, so every prefix of the corpus keeps the days in proportion.

**Size.** 145,588 repos:

| Day | Repos |
|---|---|
| 10 March | 48,438 |
| 11 March | 49,142 |
| 12 March | 48,008 |

**Samples used:**

| Sample | 10 March | 11 March | 12 March |
|---|---|---|---|
| 20k | 6,654 | 6,751 | 6,595 |
| 100k | 33,271 | 33,754 | 32,975 |

**Reproducibility.** Running the corpus build again produces a byte-identical file (SHA-256 `1ee3cc9c…8e71`).

**Embeddings.** The descriptions are embedded the way `RepoEnricher` embeds them: all-MiniLM-L6-v2, 384 dimensions, 256 tokens, through `Embedder.checked`. This took 255 s for 100,000 repos. The embedding files record the corpus hash and the model file hash, and the experiment refuses files that don't match.

**Limitations of the corpus.** These are stated on purpose.

- **Descriptions only.** In production, a repo the enricher fetched is embedded from its README or GitHub description. Which repos would have been fetched cannot be known from GH Archive, so every repo here uses Q1's description. Text from READMEs is longer and may cluster differently.
- **Order of requests is approximate.** Within one micro-batch, Q1 does not sort requests. The "last request wins" rule therefore approximates the enricher's order.
- **Repos with conflicting descriptions.** 1,760 repos have repeated requests with different descriptions; only the last one is kept.
- **Repos created more than once.** 4,363 repos have more than one request, and 502 of them span more than one day. One repo has 739 requests.

## Results: recall@10, time and memory

| n | Layout | Recall@10 (main) | p50 / p95 / min | Recall (written) | Candidates (share) | Per query p50 / p95 | All queries, LSH vs exact | Memory, LSH vs exact | Index |
|---|---|---|---|---|---|---|---|---|---|
| 20k | 32 × 4 | **0.999** | 1.0 / 1.0 / 0.9 | 1.00 | 18,357 (91.8 %) | 10.64 / 11.46 ms | 10.86 s vs 9.03 s | 66.8 vs 63.5 MB | 2.9 MB |
| 20k | **16 × 8** | **0.639** | 0.7 / 1.0 / 0.0 | 0.585 | 2,110 (10.6 %) | 1.23 / 1.84 ms | 1.28 s vs 9.03 s | 65.9 vs 63.5 MB | 2.1 MB |
| 20k | 10 × 12 | **0.274** | 0.1 / 1.0 / 0.0 | 0.175 | 193 (1.0 %) | 0.13 / 0.54 ms | 0.18 s vs 9.03 s | 67.8 vs 63.5 MB | 4.0 MB |
| 100k | 32 × 4 | **1.000** (0.9995) | 1.0 / 1.0 / 0.9 | 1.00 | 91,787 (91.8 %) | 55.4 / 57.4 ms | 56.4 s vs 44.7 s | 332.4 vs 317.5 MB | 14.5 MB |
| 100k | **16 × 8** | **0.734** | 0.8 / 1.0 / 0.0 | 0.680 | 10,560 (10.6 %) | 6.54 / 9.69 ms | 6.77 s vs 44.7 s | 325.9 vs 317.5 MB | 8.0 MB |
| 100k | 10 × 12 | **0.374** | 0.2 / 1.0 / 0.0 | 0.230 | 969 (1.0 %) | 0.46 / 2.97 ms | 0.69 s vs 44.7 s | 324.9 vs 317.5 MB | 7.0 MB |

How to read the table:

- **Candidates** is the mean number of candidates per query and its share of the other n − 1 repos.
- **"All queries"** is the median of 3 runs over the 1,020 queries.
- **No query was empty:** every query had at least one candidate in every setting.

### What the numbers say

- **The production setting (16 × 8) is below the 0.8 recall target.** It finds about 64 % (20k) and 73 % (100k) of the true top 10, from about 10.6 % of the corpus.
  - It is about 7× faster than exact search at 20k and 6.6× faster at 100k.
  - For the written queries, recall is lower (0.59 / 0.68).
  - Some queries get none of their true neighbours (min 0.0).
  - Recall rises with n, probably because a larger corpus has more close neighbours, and a close neighbour is more likely to share a band.
- **32 × 4 is close to exact search, and no faster.** It returns about 92 % of the corpus as candidates, so it gives almost perfect recall but is slower than exact search because of the extra lookup. It is not a useful setting here.
- **10 × 12 is the fastest and the least accurate.** It returns about 1 % of the corpus as candidates and is 52–65× faster than exact search, but finds only 27–37 % of the true neighbours.
- **LSH does not save memory here; it costs a little.** The index adds 2–15 MB on top of the vector table, which both methods need. The saving is in time: the number of cosines computed per query.
- **Trade-off for the team.** A layout between 4 and 8 bits per band reaches the 0.8 target at a higher candidate share: 21 × 6 was evaluated, see the next section. Production is unchanged here.

## Alternative layout: 21 bands × 6 bits (evaluation only)

Evaluated on 2026-12-12, with Omar's approval, as a candidate replacement for production's 16 × 8. Nothing in production changed: `lsh_config`, the stored `lshBands`, the enricher and the Python API all stay at 16 × 8.

**Setup.** The method is the same as above:
- the production hyperplanes from seed 20261207, using the first 126 of the 128 (planes 126 and 127 unused)
- the same corpus, embeddings and datasets (20k and 100k, with the same day counts)
- the same 1,000 main queries and 20 written queries
- exact cosine as ground truth, and 3 repeats

It runs on its own entry point, `LshCandidateExperiment`, so the six registered documents above were neither rerun nor replaced. The two new documents have their own `_id`s (`bands=21, bitsPerBand=6, planes=126`).

| n | Layout | Recall@10 (main) | p50 / p95 / min | Recall (written) | Candidates (share) | Per query p50 / p95 | All queries, LSH vs exact | Memory, LSH vs exact | Index |
|---|---|---|---|---|---|---|---|---|---|
| 20k | 16 × 8 (production) | 0.639 | 0.7 / 1.0 / 0.0 | 0.585 | 2,110 (10.6 %) | 1.23 / 1.84 ms | 1.28 s vs 9.03 s | 65.9 vs 63.5 MB | 2.1 MB |
| 20k | **21 × 6** | **0.894** | 1.0 / 1.0 / 0.1 | 0.870 | 7,666 (38.3 %) | 4.35 / 5.55 ms | 4.48 s vs 9.03 s | 65.7 vs 63.5 MB | 1.8 MB |
| 100k | 16 × 8 (production) | 0.734 | 0.8 / 1.0 / 0.0 | 0.680 | 10,560 (10.6 %) | 6.54 / 9.69 ms | 6.77 s vs 44.7 s | 325.9 vs 317.5 MB | 8.0 MB |
| 100k | **21 × 6** | **0.940** | 1.0 / 1.0 / 0.2 | 0.905 | 38,341 (38.3 %) | 23.1 / 28.7 ms | 23.6 s vs 44.5 s | 326.4 vs 317.5 MB | 8.5 MB |

The exact side was measured again in this run: 9.03 s at 20k and 44.5 s at 100k, against 44.7 s in the registered run. No query was empty.

**What it shows.**
- **21 × 6 meets the 0.8 recall@10 target at both sizes:** 0.894 at 20k and 0.940 at 100k. Written-query recall is 0.870 and 0.905.
- **The cost is 3.6× as many candidates.** 21 × 6 compares 38 % of the corpus per query, against 10.6 % for 16 × 8. Per-query time rises to 4.4 ms (20k) and 23 ms (100k), against 1.2 and 6.5 ms. That is only about 2× faster than exact search, against 6.6–7× for 16 × 8.
- **The candidate share doesn't shrink as the corpus grows** (38.3 % at both sizes), so query time grows in proportion to the corpus.
- **Memory is about the same.** The index is 1.8 MB (20k) and 8.5 MB (100k).
- **In production the cost would mostly be MongoDB.** Each query would read about 38 % of the searchable `repos` documents, with their 384-number embeddings. These timings are in-memory JVM only and don't include that.
- **Precision@5 is not measured for 21 × 6.** The judgments cover only the top 5 that 16 × 8 returned. 21 × 6 can return repos that were never judged, so its precision would need new judgments. Written-query recall against exact search is the comparable number available.

**Adopting it would mean:** a new `lsh_config` (21 × 6), recomputing every stored repo's `lshBands` from its stored embedding (no re-embedding), and the same change in the Python API. The team decides; nothing here does it.

## Results: precision@5 of free-text search (production 16 × 8, n = 100,000)

**How the sheet was made.** `EmbedCorpus judge` ran the real `SimilarRepos.searchEmbedding` at the production setting over the 100,000-repo corpus. It wrote the top 5 for each written query to `search-judgments.tsv`: 100 rows across 20 queries.

**Who judged, and from what.** Judgments were AI-assisted, drafted by Claude and reviewed by a project contributor. Each result was judged **only from its description in `search-judgments.tsv`**, the same text the corpus embedded. The repo name was not used as evidence, and nothing else was consulted: no READMEs, GitHub pages or other lookups.

**Judging rule (strict, literal).** A result is relevant only when its description gives explicit evidence for all three of these:
- the kind of thing the query asks for (a library, bot, operator, plugin, config, dashboard and so on)
- its main purpose
- every technology or platform the query names

Nothing missing is inferred. A plant-disease model is not counted as a leaf-image model unless the description says leaf images, "Whisper" is not counted as "OpenAI Whisper", and "managing expenses" is not counted as "tracking expenses". Soft qualifiers that describe motive or quality are not required unless the description contradicts them: "fast", "accessible", "self-hosted", "personal", "distracting". "Real-time" in query 16 is required.

**Categories.** Every result is in one of three categories, listed with a reason in [`search-judgments-review.tsv`](search-judgments-review.tsv):

| Category | Results | Strict value | Lenient value |
|---|---|---|---|
| `relevant`: explicit evidence for every requirement | 14 | 1 | 1 |
| `not_relevant`: a different kind of thing, purpose, target or technology | 35 | 0 | 0 |
| `insufficient_evidence`: nothing contradicts the query, but the description doesn't state a requirement | 51 | 0 | 1 |

**Scoring.** Precision@5 is the number of relevant results divided by 5. A missing rank counts as not relevant.
- **Strict precision@5 is the primary result.** Insufficient evidence counts as 0. It is the `relevant` column of `search-judgments.tsv`, and the table below is written by:
  ```bash
  sbt --java-home <JDK 21> "enricher/runMain starstorm.enricher.similar.EmbedCorpus precision"
  ```
- **Lenient precision@5 is an upper bound, not a result.** Insufficient evidence counts as 1. It shows how much the strict number could rise if every vague description were in fact a match. It is computed from the `lenient` column of the review file.

### Strict precision@5 (primary result)

<!-- precision:start -->
| # | Query | Relevant in top 5 | Precision@5 |
|---|---|---|---|
| 1 | MCP server that lets an LLM query a PostgreSQL database | 0 of 5 | 0.00 |
| 2 | Python framework for orchestrating multi-agent LLM workflows | 0 of 5 | 0.00 |
| 3 | fast command-line file search tool written in Rust | 0 of 5 | 0.00 |
| 4 | accessible React component library styled with Tailwind CSS | 0 of 5 | 0.00 |
| 5 | Kubernetes operator that automates database backups | 0 of 5 | 0.00 |
| 6 | Discord bot for server moderation and role assignment | 0 of 5 | 0.00 |
| 7 | Telegram bot that downloads YouTube videos | 1 of 5 | 0.20 |
| 8 | chatbot that answers questions about PDF documents using retrieval-augmented generation | 2 of 5 | 0.40 |
| 9 | web scraper that tracks Amazon product prices | 0 of 5 | 0.00 |
| 10 | deep learning model that detects plant diseases from leaf images | 2 of 5 | 0.40 |
| 11 | REST API for a to-do app with Node.js, Express and MongoDB | 0 of 5 | 0.00 |
| 12 | Flutter app for tracking personal expenses | 4 of 5 | 0.80 |
| 13 | self-hosted vector database for semantic search over embeddings | 0 of 5 | 0.00 |
| 14 | ERC-20 token smart contract in Solidity | 0 of 5 | 0.00 |
| 15 | Minecraft server plugin that adds an economy system | 0 of 5 | 0.00 |
| 16 | real-time dashboard for stock market data | 1 of 5 | 0.20 |
| 17 | browser extension that blocks distracting websites | 1 of 5 | 0.20 |
| 18 | 2D platformer game made with Unity in C# | 0 of 5 | 0.00 |
| 19 | Neovim configuration in Lua with LSP and autocompletion | 0 of 5 | 0.00 |
| 20 | speech-to-text transcription app using OpenAI Whisper | 3 of 5 | 0.60 |
| | **Mean** | | **0.14** |
<!-- precision:end -->

### Lenient precision@5 (upper bound only)

Insufficient evidence counts as relevant here. This is an upper-bound estimate, not a measured result.

| # | Query | Relevant / not relevant / insufficient | Strict | Lenient (upper bound) |
|---|---|---|---|---|
| 1 | MCP server that lets an LLM query a PostgreSQL database | 0 / 3 / 2 | 0.00 | 0.40 |
| 2 | Python framework for orchestrating multi-agent LLM workflows | 0 / 4 / 1 | 0.00 | 0.20 |
| 3 | fast command-line file search tool written in Rust | 0 / 3 / 2 | 0.00 | 0.40 |
| 4 | accessible React component library styled with Tailwind CSS | 0 / 1 / 4 | 0.00 | 0.80 |
| 5 | Kubernetes operator that automates database backups | 0 / 3 / 2 | 0.00 | 0.40 |
| 6 | Discord bot for server moderation and role assignment | 0 / 0 / 5 | 0.00 | 1.00 |
| 7 | Telegram bot that downloads YouTube videos | 1 / 1 / 3 | 0.20 | 0.80 |
| 8 | chatbot that answers questions about PDF documents using retrieval-augmented generation | 2 / 0 / 3 | 0.40 | 1.00 |
| 9 | web scraper that tracks Amazon product prices | 0 / 1 / 4 | 0.00 | 0.80 |
| 10 | deep learning model that detects plant diseases from leaf images | 2 / 0 / 3 | 0.40 | 1.00 |
| 11 | REST API for a to-do app with Node.js, Express and MongoDB | 0 / 0 / 5 | 0.00 | 1.00 |
| 12 | Flutter app for tracking personal expenses | 4 / 0 / 1 | 0.80 | 1.00 |
| 13 | self-hosted vector database for semantic search over embeddings | 0 / 3 / 2 | 0.00 | 0.40 |
| 14 | ERC-20 token smart contract in Solidity | 0 / 3 / 2 | 0.00 | 0.40 |
| 15 | Minecraft server plugin that adds an economy system | 0 / 5 / 0 | 0.00 | 0.00 |
| 16 | real-time dashboard for stock market data | 1 / 3 / 1 | 0.20 | 0.40 |
| 17 | browser extension that blocks distracting websites | 1 / 4 / 0 | 0.20 | 0.20 |
| 18 | 2D platformer game made with Unity in C# | 0 / 1 / 4 | 0.00 | 0.80 |
| 19 | Neovim configuration in Lua with LSP and autocompletion | 0 / 0 / 5 | 0.00 | 1.00 |
| 20 | speech-to-text transcription app using OpenAI Whisper | 3 / 0 / 2 | 0.60 | 1.00 |
| | **Mean** | 14 / 35 / 51 | **0.14** | **0.65 (upper bound)** |

### What the precision says

- **Strict precision@5 is 0.14.** Only 14 of the 100 results have descriptions that explicitly meet every requirement.
- **The upper bound is 0.65.** About half of the results (51) are the right kind of thing but too vague to confirm. The descriptions are often a few words, such as "Discord bot", "neovim config" or "API made with Node.js with Express and MongoDB". Queries 6, 11 and 19 are 0.00 strict and 1.00 lenient for this reason.
- **Under the two judgment policies, Precision@5 ranges from 0.14 (strict, primary) to 0.65 (lenient, upper-bound scenario). The actual relevance of insufficient-evidence results remains unverified.** With description-only text, this evaluation cannot narrow it further. Descriptions are all this corpus has; production repos the enricher fetched are embedded from their READMEs, and such repos might score differently.
- **Searches for specific, popular project types do well.** Query 12 (Flutter expense tracker) scores 0.80 strict, query 20 (Whisper transcription) 0.60, and queries 8 and 10 0.40. A query that combines a rare purpose with a stack does poorly: query 15 (Minecraft economy plugin) gets no match even under the lenient count.
- **Some results match only on technology words.** For example, React + Tailwind portfolios rank for "React component library", a sign that the embedding weighs technology words heavily.
- **Only 20 queries, one judge.** The results are indicative, not statistically strong.

## How to reproduce

The evaluation uses its own MongoDB in `data/eval/mongo`, on port 27018, with database `starstorm_eval`. Spark needs JDK 21.

LSH is not in `Experiments.All`, so a plain accuracy run (`batch-eval`, or `EvalRunner` with no structure) never needs these files or this much memory. It runs only through `LshExperiment`'s own entry point, which accepts the same options as `EvalRunner`.

```bash
J21=<path to JDK 21>
sbt --java-home $J21 'set batch / run / javaOptions += "-Xmx8g"' "batch/runMain starstorm.batch.eval.LshCorpus --from=2025-03-10 --to=2025-03-12"
sbt --java-home $J21 "enricher/runMain starstorm.enricher.similar.EmbedCorpus embed --limit=100000"
MONGO_URI=mongodb://127.0.0.1:27018 MONGO_DATABASE=starstorm_eval \
  sbt --java-home $J21 'set batch / run / javaOptions += "-Xmx8g"' "batch/runMain starstorm.batch.eval.LshExperiment --date=2025-03-12 --repeats=3"
MONGO_URI=mongodb://127.0.0.1:27018 MONGO_DATABASE=starstorm_eval \
  sbt --java-home $J21 'set batch / run / javaOptions += "-Xmx8g"' "batch/runMain starstorm.batch.eval.LshCandidateExperiment --date=2025-03-12 --repeats=3"   # 21 x 6, evaluation only
sbt --java-home $J21 "enricher/runMain starstorm.enricher.similar.EmbedCorpus judge --n=100000"
```

The files under `data/eval/lsh/` (corpus, embeddings) are gitignored. Each step refuses to overwrite existing output unless it is given `--force`.
