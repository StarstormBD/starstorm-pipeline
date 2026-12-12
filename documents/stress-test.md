# Stress test: the full pipeline at 10x and 50x (STA-23)

Measured on 2026-12-12 on Omar's PC (16 GB of RAM), code at `dev` `4c88db9`. Both runs replay the same day with every part of the pipeline running.

## Result

**On this PC the full pipeline sustains 10x but not 50x.**

- **At 10x** every query keeps up, 282 of 285 windows reach MongoDB within 30 seconds, and all 255 alerts are correct.
- **At 50x** four of the five streaming queries keep up. The fifth, `q1-windows` (window counts and the top 10), falls behind by up to 1.56 million events and needs 3.7 minutes to catch up after the replay ends. Nothing crashed and the window counts are exact, but 3 repos got wrong alerts.
- **The limit at 50x is the PC, not Q1's code.** With only the producer, Q1 and Q2 running, the same code keeps up at 50x on the same PC.
- **Not tested yet:** 10x on an 8 GB laptop.

| | 10x | 50x |
|---|---|---|
| Replay of the whole day | 2 h 24 min | 29.0 min |
| Events per second, average / busiest hour | 695 / 809 | 3,471 / 4,035 |
| `q1-windows` processed during the replay | 695 events/s | 2,550 events/s |
| Age of the newest event `q1-windows` has processed, median / max | 3.5 / 41 s | 142 / 458 s |
| Most events waiting for `q1-windows` | 27,000 | 1,563,000 |
| Windows in MongoDB within 30 s (N2) | 282 of 285 | 142 of 285 |
| Alerts opened within 30 s (N2) | 254 of 255 | 141 of 257 |
| Windows identical to the reference run | 285 of 285 | 285 of 285 |
| Alerts | 255, all correct | 257, 3 repos wrong |
| **Keeps up** | **Yes** | **No** |

![Seconds until each window reached MongoDB, at 10x and 50x](images/stress-test-10x-vs-50x.svg)

Against the targets:

| Target | Result |
|---|---|
| **SC-004 / N1:** 10x on an 8 GB laptop | **Open.** 10x is sustained on this 16 GB PC; see [The 8 GB laptop](#the-8-gb-laptop) |
| **SC-004 / N1:** 50x on a 16 GB laptop | **Not met** with the full pipeline. Met with only the producer, Q1 and Q2 |
| **SC-001 / N2:** results in MongoDB within 30 s of the watermark passing the window's end | **At 10x:** met for 99% of windows and alerts. **At 50x:** met for about half |

## Setup

- **Data:** all of 12 March 2025, 6,005,191 events. The producer kept its pace in both runs: at 10x every hour took 360.0 s, as planned; at 50x 23 of 24 hours took 71.8–72.2 s against a target of 72.0 s, and the last took 73.9 s. Within an hour it was at times a few seconds late (at most 8 s at 10x and 14 s at 50x) and then caught up. Ages and delays below count from the planned send time, so they include this.
- **Running in both:** producer, Q1, Q2, Q3, the enricher (real GitHub tokens) and the explainer (Groq, `qwen/qwen3.8-27b`), with Kafka and MongoDB, all in Docker. Same images and default settings: 1 GB per Spark driver, at most 100,000 records per micro-batch. Only the replay speed differs.
- **Start:** empty Kafka and MongoDB, baselines from 10–11 March. The Spark jobs were started before the producer.
- **PC:** Intel i5-9400F (6 cores, no hyper-threading), 15.9 GB of RAM, Windows 11. Docker had 7.7 GB of it plus 2 GB of swap.
- **Not a clean machine:** other programs were open, such as Chrome, VS Code and Discord, and not exactly the same ones in both runs. Windows had about 1 GB of free memory for most of both runs. Small differences between the two runs mean nothing.
- **One run per speed.**

The figures come from Spark's own progress record of every micro-batch.

## Throughput

| Query | 10x: batch time, median / p95 | 10x: event age, median / max | 50x: batch time, median / p95 | 50x: event age, median / max | Keeps up at 50x |
|---|---|---|---|---|---|
| `q1-windows`: counts, top 10 | 4.1 / 11.3 s | 3.5 / 41 s | 34.5 / 65.6 s | 142 / 458 s | **No** |
| `q1-window-users`: distinct users | 4.5 / 8.5 s | 3.9 / 26 s | 16.7 / 32.8 s | 18 / 80 s | Yes |
| `q1-new-repos`: new repos to enrich | 1.9 / 3.8 s | 1.3 / 18 s | 6.6 / 17.0 s | 6 / 52 s | Yes |
| `q3-attention`: attention score | 1.6 / 3.0 s | 1.0 / 21 s | 2.7 / 6.2 s | 2 / 33 s | Yes |
| `q2-alerts`: alerts, star farms | 1.3 / 2.9 s | – | 2.6 / 6.4 s | – | Yes |

Event age is the time since the newest event a query has processed was due to be sent, measured when a micro-batch ends. A query keeps up when this returns to its normal level after a peak. It is not given for `q2-alerts`, which also reads Q1's finished windows and so has no single event age; its backlog of raw events stayed small (median 7,000 events at 50x).

The two charts show the same thing as the number of events waiting. **Their scales differ by 50 times.** At 10x the backlog rises for a moment and clears again; the highest peak is one of the slow bursts described [below](#time-from-window-to-mongodb). At 50x the backlog of `q1-windows` grows for most of the replay and clears only after it ends.

![Events waiting to be processed by each streaming query during the 10x replay](images/stress-test-10x-backlog.svg)

![Events waiting to be processed by each streaming query during the 50x replay](images/stress-test-50x-backlog.svg)

2,550 events/s is about 37x on average, so the limit in these conditions is somewhere near 35x. That is an estimate from the 50x run; we have not tested a speed between 10x and 50x.

## Time from window to MongoDB

From the watermark passing the window's end (this is N2):

| Result | 10x: median / p95 / max | 10x: over 30 s | 50x: median / p95 / max | 50x: over 30 s |
|---|---|---|---|---|
| Window counts and top 10 | 9.3 / 19.1 / 33.3 s | 3 of 285 | 30.4 / 57.6 / 107.0 s | 143 of 285 |
| Distinct users | 5.3 / 9.7 / 25.7 s | 0 of 285 | 16.7 / 32.6 / 63.7 s | 27 of 285 |
| Alerts (opened) | 8.6 / 13.5 / 31.0 s | 1 of 255 | 28.9 / 67.9 / 95.2 s | 116 of 257 |

N2 starts when Spark's watermark moves, so it leaves out the time events wait in the backlog. Counted from the moment the event that closes the window is sent, which is what a user would notice:

| Result | 10x: median / max | 50x: median / max |
|---|---|---|
| Window counts and top 10 | 15 / 59 s | 327 / 542 s |
| Distinct users | 12 / 42 s | 49 / 130 s |
| Alerts (opened) | 14 / 51 s | 385 / 544 s |

The slowest windows at 10x came in a few short bursts, the longest about 3 minutes. During them Windows was moving a lot of memory to and from disk. In one burst Kafka also stopped answering for a few seconds and 98 writes had to be retried. The pipeline recovered by itself and lost nothing.

## Why Q1 falls behind at 50x

**Too many programs share 6 cores and too little memory.** The STA-14 run, earlier the same day, replayed the same data at 50x with the same Docker image, but with only the producer, Q1 and Q2 running. The enricher and explainer were started after the replay, and Q3 was not used:

| Window counts and top 10, from the event that closes the window being sent | 50x: producer, Q1, Q2 | 50x: full pipeline |
|---|---|---|
| Median | 8.8 s | 327 s |
| p95 | 33.8 s | 501 s |
| Max | 50.8 s | 542 s |
| Over 30 s | 22 of 285 | 285 of 285 |

The full 50x run shows the same cause:

- **Tasks wait instead of computing:** in a sample five minutes into the replay, Q1's slowest stages had 27–42 s of task time, of which 2–6 s was CPU time and 2–7 s garbage collection.
- **Faster once the load drops:** after the producer stopped and the other queries ran out of input, `q1-windows` processed 8,400 events/s, more than twice what 50x needs. Its median batch went from 34.5 s to 11.1 s.

We don't know yet how much of the extra load comes from Q3, the enricher, or the other programs open on the PC. The first thing to try is limiting the enricher to one core, because it is expected to run behind at 50x anyway.

### CPU and memory

| Container | 10x: CPU, average (100% = 1 core) | 50x: CPU, average | 10x: memory, max | 50x: memory, max |
|---|---|---|---|---|
| Q1 | 195% | 159% | 1.7 GB | 1.7 GB |
| Q3 | 123% | 106% | 1.5 GB | 1.4 GB |
| Q2 | 105% | 99% | 1.5 GB | 1.5 GB |
| Enricher | 72% | 129% | 0.4 GB | 0.3 GB |
| Kafka | 47% | 60% | 0.7 GB | 0.7 GB |
| MongoDB | 21% | 27% | 0.5 GB | 0.5 GB |
| Producer | 11% | 32% | 0.6 GB | 0.6 GB |
| Explainer | 3% | 12% | 0.2 GB | 0.1 GB |
| **Whole PC, all programs** | **97% busy** | **95% busy** | | |

- **The CPU is as busy at 10x as at 50x.** The streaming queries have no pause between micro-batches: each one starts as soon as the last ends, so they use whatever CPU is free. At 10x that gives many small batches, at 50x fewer large ones. CPU use therefore does not show how much room is left; event age does.
- **Memory is the same at both speeds.** The containers together used 6.2 GB most of the time and 6.5 GB at most. Both runs used nearly all of Docker's 2 GB of swap.

## The 8 GB laptop

We expect the full pipeline not to fit on an 8 GB laptop with the current settings. The containers needed about 6.2 GB at both speeds, and Docker Desktop on Windows gets only half of the RAM by default, about 4 GB on such a laptop. This is a conclusion from the memory figures above, not a test.

To meet this half of SC-004, the laptop would need less memory per Spark driver, or only the producer, Q1 and Q2 during the replay, or both. This still has to be tried.

## Wrong alerts for 3 repos at 50x

We compared both runs with the STA-14 run of the same day, whose numbers match the earlier verified runs:

- **Windows:** all 285 are identical in both runs, including the top 10s and distinct users. So are all 267,982 `repo_windows` rows.
- **Alerts at 10x:** all 255 are identical.
- **Alerts at 50x:** 257 instead of 255. 252 are identical, and 3 repos differ:

| Repo | Correct (reference and 10x) | 50x |
|---|---|---|
| `microsoft/typescript-go` | 01:00–02:05, peak 58 | 01:05–02:05, peak 44 |
| `openai/openai-agents-python` | one alert, 00:20–07:05 | split in two: 00:20–06:15 and 06:30–07:05 |
| `karlmorris/FragmentRefactorLab` | one alert, 19:00–19:20 | split in two: 19:00–19:05 and 19:15–19:20 |

**Cause.** Q1 writes several finished windows to `repo-windows` at once, from parallel tasks, so a repo's windows are not in time order in Kafka. If Q2 starts a micro-batch while that write is half done, it can read a later window first. Two things can then go wrong:

- The earlier window arrives in the next micro-batch, and Q2 skips it as already processed. For `typescript-go`, the 01:05 window was read at 12:25:41.9 and the 01:00 window, the peak, was written 0.6 s later.
- The later window closes the alert, and the earlier one then opens a new alert.

The problem needs Q1 to finish several windows in one micro-batch, so it is far more common when Q1 is slow or catching up, which can also happen after a restart:

| | 10x | 50x |
|---|---|---|
| `repo_windows` rows that reached Q2 in a later micro-batch than a newer window of the same repo | 9 | 904 |
| Repos with a wrong alert | 0 | 3 |

Most late rows do no harm, because the order only matters for a repo with an open alert. But 9 is not 0, so 10x makes a wrong alert unlikely, not impossible.

**Proposed fix, not tested:** in Q1's `publishRepoWindows`, partition the rows by repo and sort each partition by window start before writing, so that each repo's windows arrive in order. This is Ahmed's code and affects Remaa's, so it is for them to decide.

## Enricher and explainer

| | 10x | 50x |
|---|---|---|
| Enricher messages handled | 8.4 per second, as fast as they came | about 17 per second, its limit here |
| Enricher messages waiting | at most 157, 0 at the end | 47,000 when the replay ended |
| GitHub look-ups | 477 | about 490 |
| LLM calls | 81, 0 failed | about 50, 0 failed |
| Alerts with a reason | 126 of 255 | 100 of 257 when we stopped it, 9 minutes after the replay |

- **Enricher:** it fell behind at 50x, as expected, but not because of GitHub's rate limit, which it never reached. Most of its work is embedding repo descriptions (about 50,000 in the 10x run), which needs CPU.
- **Explainer:** it kept up in both runs. At 10x the other 129 alerts have no reason because there is no README or description to explain from: GitHub no longer finds the repo for 113 of them, and 16 have neither. At 50x some alerts were also still waiting for the enricher.

## Still to do

1. **10x on an 8 GB laptop** (SC-004), with smaller memory settings or without Q3, the enricher and the explainer. A full day takes 2.4 hours.
2. **50x again on a quieter PC**, with the enricher limited to one core, to see whether 50x can be sustained.
3. **Fix the alert order problem**, then check that a 50x run gives the same 255 alerts.

Until then, use 10x when the whole pipeline has to run during the replay.

## Run it again

Use a separate Compose project, so the main database is not touched. Spark's per-batch figures need one extra log setting, mounted into Q1, Q2 and Q3 as `/opt/spark/conf/log4j2.properties`: Spark's default file plus

```properties
logger.progress.name = org.apache.spark.sql.execution.streaming.MicroBatchExecution
logger.progress.level = info
```

With that mount and the speed in an override file (`stress.yml`):

```bash
DC="docker compose -p starstorm-stress -f docker-compose.yml -f stress.yml"
$DC up -d
$DC --profile batch run --rm batch-baselines
$DC --profile pipeline up -d q1-windows q2-alerts q3-attention enricher explainer   # wait for "Q1/Q2/Q3 running" in the logs
$DC --profile pipeline up -d producer
$DC logs q1-windows | grep -A 60 "made progress"                                    # rates, durations, offsets, watermark
```

The raw logs, samples and analysis scripts of both runs are on Omar's PC in `data/stress-test/` (not in git).
