# StarStorm pipeline

Scala pipeline for StarStorm, the GitHub Trend Radar (Big Data Engineering, An-Najah, Fall 2026): GH Archive → producer → Kafka → Spark Structured Streaming and Spark SQL → MongoDB, plus an enricher (GitHub API, embeddings, LSH) and an LLM explainer.

- Design documents: [`documents/`](documents/README.md)
- Kafka message and MongoDB document shapes: [`documents/contracts.md`](documents/contracts.md)
- Status and next steps: [`PROGRESS.md`](PROGRESS.md)
- Using an AI agent? It reads [`AGENTS.md`](AGENTS.md)

## Prerequisites

- **Docker Desktop**, with at least 6 GB of memory (Settings → Resources)
- **JDK 17** and **sbt** (`winget install sbt.sbt` on Windows), to build the jars
- **Git Bash** on Windows, for the scripts

## Run it

```bash
# 1. Settings and secrets (once). Fill in GitHub tokens and the Groq key; only the enricher and explainer need them.
cp .env.example .env

# 2. GH Archive data for 10-12 March 2025 (once, 72 files, about 8.6 GB). Or copy a teammate's data/ folder.
scripts/download-data.sh
scripts/download-model.sh   # the enricher's embedding model (once, about 90 MB, into data/models/)

# 3. Kafka, MongoDB and the Kafka topics
docker compose up -d
docker compose ps        # kafka and mongo "healthy", kafka-init "Exited (0)"

# 4. Build the jars (after every code change)
sbt assembly

# 5. The pipeline: producer, Q1-Q3, enricher, explainer
docker compose --profile pipeline up -d --build

# 6. Batch jobs, when needed
docker compose --profile batch run --rm batch-baselines   # before the replay: baselines from 10-11 March
docker compose --profile batch run --rm batch-insights    # after the replay and the explainer: the day's four insights
sbt "batch/runMain starstorm.batch.insights.InsightCharts"   # then their charts and tables -> data/insights/
docker compose --profile batch run --rm batch-eval        # accuracy runs, approximate vs exact -> eval_runs
sbt "batch/runMain starstorm.batch.eval.EvalCharts"       # then the error-vs-memory charts -> data/accuracy/
```

A pipeline service starts only once its code exists; each ticket adds its main class (see `docker-compose.yml`).

| What | Command |
|---|---|
| Follow a service's logs | `docker compose logs -f producer` |
| Spark UIs (Q1, Q2, Q3) | http://localhost:4040, 4041, 4042 |
| MongoDB shell | `docker compose exec mongo mongosh starstorm` |
| Stop everything | `docker compose --profile pipeline down` |
| Start over with empty Kafka and MongoDB | `docker compose --profile pipeline down -v` |

### Live mode (today's GitHub activity)

The same pipeline runs on the GH Archive hourly feed. The only setting that changes is the source:

```bash
# 1. In .env
STARSTORM_SOURCE=live

# 2. Kafka, MongoDB and the topics, as above
docker compose up -d

# 3. In its own terminal, left running: baselines from the 2 previous days now, then every night at 00:30 UTC
#    (it downloads missing files of those days, runs batch-baselines and restarts q2-alerts)
scripts/live-baselines.sh

# 4. The pipeline, once step 3 has printed "Baselines done"
docker compose --profile pipeline up -d --build

# 5. Optional, in its own terminal: the day's insights, now and then every hour at 10 past
scripts/live-insights.sh
```

The producer downloads each new hour into `data/` as soon as GH Archive publishes it (about 5 minutes after the hour ends) and sends it at once, so results run about an hour behind real time. In between, the `status` document shows the last hour sent (`lastFile`), when the next one is expected (`nextFileExpectedAt`) and `delayed: true` once it is 30 minutes late. An hour that never arrives is logged and skipped when a later one is out. After a restart, the producer goes on from the hour after `lastFile`.

Going from live back to replay: start over with `docker compose --profile pipeline down -v`. The streaming jobs' watermarks are then in 2026, so they would drop every 2025 event as late. Going from replay to live needs no reset, though a fresh start keeps the two days' results apart.

## Settings

All settings are in [`conf/application.conf`](conf/application.conf), loaded with `StarStormConfig.load()`. Any value with a `${?NAME}` line can be overridden by the environment variable `NAME`. For example, put `STARSTORM_REPLAY_SPEED=50` in `.env` and restart the producer. The file is mounted into the containers, so changing it needs no rebuild. Key meanings: [contracts.md](documents/contracts.md#config).

## Running a job outside Docker

With Kafka and MongoDB up (step 3), jobs also run from sbt or the IDE against `localhost:9092` and `localhost:27017`:

```bash
sbt producer/run
sbt producer/test
sbt "streaming/runMain starstorm.streaming.windows.WindowsJob"
sbt "batch/runMain starstorm.batch.eval.EvalRunner hll --repeats=1"   # one structure's accuracy runs
# lsh is not in the plain run: it has its own entry point (starstorm.batch.eval.LshExperiment), needs its corpus and embeddings, JDK 21 and -Xmx8g; see documents/search-evaluation.md
```

sbt doesn't read `.env`, so set any variables in your shell or IDE run configuration. On Windows, Spark streaming checkpoints need `HADOOP_HOME` pointing to a folder with `bin/winutils.exe`.

The producer replays 12 March 2025 at `starstorm.replay.speed` (one GitHub hour in 60 / speed minutes) and exits when hour 23 is sent. It logs one line per hour, e.g. `2025-03-12-15: 283,110 events in 72.0 s (target 72.0 s at 50x)`. A different speed for one run:

```bash
STARSTORM_REPLAY_SPEED=50 sbt producer/run                 # Git Bash
$env:STARSTORM_REPLAY_SPEED=50; sbt producer/run          # PowerShell
STARSTORM_SOURCE=live sbt producer/run                     # live mode: runs until Ctrl+C
```

## Troubleshooting

- **Port 27017 is already in use** (a MongoDB installed on the laptop): add `MONGO_HOST_PORT=27018` to `.env`, and use `MONGO_URI=mongodb://localhost:27018` for jobs run outside Docker.
- **Git Bash turns `/opt/...` into `C:/Program Files/Git/opt/...`** in `docker` commands: put `MSYS_NO_PATHCONV=1` in front of the command.
- **Docker runs out of memory on an 8 GB laptop:** set `SPARK_DRIVER_MEMORY=768m` in `.env`, or run fewer services at a time.

## Folder owners

Layout: ERD-01 §6.5. Change someone else's folder only through a pull request they review.

| Folder | Owner |
|---|---|
| `build.sbt`, `project/`, `conf/`, `docker/`, `docker-compose.yml`, `scripts/`, `modules/common/`, `modules/producer/`, `batch/insights`, `batch/eval` | Omar |
| `streaming/windows`, `streaming/attention` | Ahmed |
| `streaming/alerts`, `batch/baselines`, `modules/explainer/` | Remaa |
| `modules/enricher/` | Reem |
