<!--
Sync Impact Report
- Version: (none) -> 0.1.0 (first draft, pending Omar's approval)
- Added: Principles I-VII, Mandatory Course Components, Delivery Rules, Governance
- Source: decisions agreed in the ERD-01 draft (v0.1, 2026-11-27) and the course brief
- Deferred TODOs: RATIFICATION_DATE (set when the team approves)
-->
# StarStorm Constitution

## Core Principles

### I. Course Requirements Are Non-Negotiable
- The system MUST use every component the course brief mandates: Kafka between source and Spark; Spark SQL/DataFrames batch processing; at least one Spark Structured Streaming query that reads from Kafka and performs a stateful windowed aggregation with a watermark; at least one probabilistic data structure solving a real scalability problem; MongoDB as the store; a dashboard that answers the stated question.
- Every feature MUST trace to either a course requirement or a user story in the spec. Work that does neither is out of scope.
- Rationale: the project is graded against the brief (proposal 5, pipeline 15, Spark SQL 10, streaming 15, probabilistic 15, results 10, report/code 10, demo 20).

### II. Live Feed Is the Source of Truth; Replay Is for Evaluation
- Live GH Archive (hourly files) MUST be the production source. The 12 March 2025 replay (with 10–11 March as baselines) MUST be used for stress tests and evaluation.
- Switching between live and replay MUST be one configuration setting. Nothing downstream of the producer may know which source is active.
- Results for a time window MUST be computed from each event's own timestamp, never from arrival time.

### III. Exact Pipeline, Measured Approximations
- The pipeline (delivery, windows, baselines, stored counts) MUST be exact. Approximation is allowed only where the exact answer needs memory that grows with traffic.
- Every probabilistic structure MUST have its parameters justified and MUST be compared with the exact result on error, memory and running time, with results stored and shown.

### IV. Scala Pipeline, Read-Only Python API
- The producer, Spark jobs, enricher and LLM explainer MUST be written in Scala.
- Python is allowed only in the API service, which MUST only read from MongoDB.

### V. Pluggable Components by Constructor Injection
- Parts expected to change (event source, spike rule, GitHub client, LLM client) MUST be interfaces with implementations chosen from one config file and passed in through constructors. Queries MUST depend only on the interface.
- Anything running inside Spark tasks MUST be serializable and MUST NOT hold open connections.

### VI. Simplicity at Course Scale
- Each pipeline stage runs as its own container talking only through Kafka and MongoDB. The read side is one API service and one web app; it MUST NOT be split further.
- No cloud deployment, no user accounts. Automated unit/integration tests are not required for v1 (may be added later); the course's evaluations (approx vs exact, stress test, alert and search checks) ARE required.

### VII. Honest, Reproducible Results
- `docker compose up` plus the commands in the README MUST run the whole system; a script MUST download the data.
- Every reported number (accuracy, throughput, alert lead time, share of deleted repos) MUST come from a recorded run. Known simulation artifacts (e.g. READMEs fetched today, not as of 2025) MUST be measured and reported, not hidden.

## Constraints
- Runs on team laptops (8 GB minimum; 16 GB for the 50x stress test).
- GitHub API: 5,000 calls/hour per token; enrichment MUST respect the rate limit and may fall behind (queued) rather than fail.
- Secrets (GitHub tokens, LLM key) live only in an untracked `.env`; the repository is public.
- AI use (the LLM feature and assistant use) MUST be acknowledged in the report.

## Delivery Rules
- Deadlines: progress check (data flowing Kafka -> Spark) in week of 6–10 Dec 2026; final submission Mon 14 Dec 2026 23:59 (public repo, 6–10 page report, ≤5 min demo video).
- Every member commits code and MUST be able to explain any part of the design.
- MUST / SHOULD / MAY in the spec mean: required for the grade or demo / planned / only if time allows. SHOULD items are cut before any MUST item slips.

## Governance
- This constitution overrides the spec, plan and tasks. A change needs agreement from Omar (team lead) and is recorded here with a version bump: MAJOR = principle removed or redefined, MINOR = principle or section added, PATCH = wording.
- Before each phase (plan, tasks, implement) the plan's Constitution Check MUST pass.

**Version**: 0.1.0 | **Ratified**: TODO(RATIFICATION_DATE): set when the team approves | **Last Amended**: 2026-11-28
