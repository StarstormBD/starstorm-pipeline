# StarStorm documents

Read these in this order. If two documents disagree, the one higher in the list wins.

| File | What it is |
|---|---|
| [constitution.md](constitution.md) | Team rules that override everything else: course requirements, Scala-only pipeline, pluggable components, honest results. |
| [ERD.md](ERD.md) | ERD-01, the engineering requirements and design: requirements R1–R13 and N1–N6, architecture, Kafka topics, MongoDB collections, interfaces, probabilistic structures, repo layout (§6.5). |
| [spec.md](spec.md) | Feature spec: user stories and acceptance scenarios per feature (F1–F13). Use it to check whether a feature is done. |
| [team-split.md](team-split.md) | Who owns which feature and folder, the handoffs between members, and the order of work. |
| [course-brief.md](course-brief.md) | The instructor's brief: mandatory components, deliverables, grading. |
| [search-evaluation.md](search-evaluation.md) | F12 results: LSH recall@10, time and memory (STA-13) and precision@5 of free-text search, with the corpus limitations. |
| [stress-test.md](stress-test.md) | STA-23 results: the full pipeline at 10x and 50x (throughput, lag, window-to-MongoDB time), its limit on one PC, and the alert order problem it found. |
| [contracts.md](contracts.md) | Kafka message and MongoDB document shapes, topic and collection names, config keys (STA-5). The same shapes are case classes in `modules/common`. |

The Word and PDF versions of the ERD live in the team's shared project files. These Markdown copies are the ones to keep up to date in the repo.
