# Feature Specification: StarStorm — GitHub Trend Radar
**Feature Branch**: `001-starstorm-trend-radar` · **Created**: 2026-11-28 · **Status**: Clarified, ready for team review

**Input**: User description: "Sharpen the StarStorm idea from ERD-01 (v0.1, 2026-11-27) and make sure every feature is clear and unambiguous."

Feature IDs F1–F13 match ERD-01. Mandatory technology is fixed in the constitution; this spec says what the system does and why.

## Clarifications
### Session 2026-11-28
- Q: What makes an account a star farm? → A: 50 or more stars within 1 hour, tuned on 10–11 March.
- Q: When a repo spikes in consecutive windows, what happens? → A: One alert per spike episode, updated in place while active, closed when the spike ends; a later spike opens a new alert.
- Q: How many quiet windows in a row close an active alert? → A: 3 (15 minutes of event time), as a setting.
- Q: Can the replay speed be changed from the web app? → A: No. Speed and source are set only in the pipeline's config file (or its env override) before starting the producer; the web app cannot change them.
- Q: Should the web app show which source and speed are running? → A: Yes, a read-only header badge (source, speed, current GitHub time; or "Live, about 1 h behind").
- Q: Are distinct active users counted per window, per repo, or both? → A: Per whole window only (all of GitHub), shown as a line chart on Rising now.
- Q: What data makes search (and its scaling test) large enough? → A: Every new repo whose creation event carries a description is embedded from that description and becomes searchable, in general and not only for tests. Enriched repos use their README instead. Live 2026 events carry no descriptions, so live search covers enriched repos only.
- Q: In live mode, what does the app show between hourly files or when one is late/missing? → A: The last completed results with "last updated" and "next file expected" times; a "GH Archive file delayed" notice after 30 minutes late; the producer retries, and a skipped hour is logged and left empty.
- Q: What filters does the Alerts page have? → A: Newest first, active alerts on top, with filters for status (active / closed), suspicious only, and category.
- Q: How does Rising now rank the top 10? → A: By attention score (stars + 2 × forks), the same measure as alerts and enrichment.

## User Scenarios & Testing *(mandatory)*

Actors:

- **Watcher**: a developer or tech analyst who wants to see what is gaining attention right now and whether it is real.
- **Maintainer**: wants to know early that their repo is spreading (same screens as the Watcher).
- **Operator**: a team member who starts the system, chooses live or replay, and runs evaluations.
- **Evaluator**: the instructor, who checks that each approximation is justified and accurate.

### User Story 1 - See what is rising now (Priority: P1) — F1, F2, F3, F9
The Watcher opens the web app and sees the 10 repositories gaining the most attention in the most recent completed 5-minute window, updated as each new window completes, without reloading the page.

**Why this priority**: it is the core question StarStorm answers and covers the pipeline, streaming and visualisation grades.

**Independent Test**: start the 12 March 2025 replay, open the Rising-now page, and check that the list changes each window and matches an exact count of the same window.

**Acceptance Scenarios**:

1. **Given** the replay is running, **When** a 5-minute window completes, **Then** the Rising-now list shows that window's top 10 within 30 seconds of the window being finalised.
2. **Given** a repo receives events only from bot accounts, **When** the window completes, **Then** those events do not count toward its rank.
3. **Given** the same event arrives twice, **When** counts are computed, **Then** it is counted once.
4. **Given** an event arrives up to 10 minutes late (event time), **When** its window has not been finalised, **Then** it is counted in its own window; later than that, it is dropped.

### User Story 2 - Get alerted when a repo spikes (Priority: P1) — F4, F7 (baselines), F9
The Watcher sees a live alert feed. An alert appears when a repo's attention in a window is far above that repo's own normal level, so always-popular repos do not alert every hour and small repos taking off do.

**Why this priority**: alerts are the "early signal" in the problem statement and the main consumer of the batch baselines.

**Independent Test**: compute baselines from 10–11 March, replay 12 March, and check that alerts fire for known launches (e.g. microsoft/typescript-go) and not for a steadily popular repo (e.g. codecrafters-io/build-your-own-x).

**Acceptance Scenarios**:

1. **Given** a repo's baseline attention is B per 5 minutes, **When** a window's attention score is ≥ 5×B and ≥ 10, **Then** an alert is raised showing repo, window, score and baseline.
2. **Given** a repo has no baseline (no stars/forks in the previous 2 days), **When** its window score is ≥ 10, **Then** it alerts.
3. **Given** the operator sets the spike rule to "fixed threshold", **When** a window's score is ≥ 20, **Then** it alerts, with no baselines needed and no other change.
4. **Given** a repo keeps spiking in consecutive windows, **When** the next window completes, **Then** no new alert is raised: the repo's open alert is updated in place (latest score, peak score, duration so far) and stays shown as active in the feed.
5. **Given** a repo has an open alert, **When** it stops meeting the spike rule for 3 consecutive completed windows (15 minutes of event time; a setting), **Then** the alert is closed with its start, end, duration and peak, and a later spike opens a new alert.

### User Story 3 - Understand why a repo is trending (Priority: P2) — F5, F6, F10
From an alert or the top 10, the Watcher opens a repo page showing its description, topics, README, attention history, its alerts, and (when available) a category and a one-sentence reason.

**Why this priority**: turns a number into an insight; depends on US1/US2.

**Independent Test**: let a repo reach attention ≥ 10 in an hour; check its page shows the README, and an alerted repo shows a category from the fixed list plus a reason.

**Acceptance Scenarios**:

1. **Given** a repo's attention score over the last hour reaches ≥ 10, or it alerts, **When** the enricher catches up, **Then** its README, description and topics are stored once and shown on its page.
2. **Given** a repo was already enriched, **When** it qualifies again, **Then** it is not fetched again.
3. **Given** the repo no longer exists on GitHub, **When** enrichment runs, **Then** it is marked "not found" and the page says so.
4. **Given** the LLM is unavailable, **When** an alert fires, **Then** the alert still appears, without a reason, and the reason appears later if the LLM recovers.
5. **Given** an alerted repo has a README, **When** the explainer runs, **Then** the alert gets exactly one category from: AI agent; MCP server or Claude skill; dev tool; security; learning resource; other.

### User Story 4 - Tell organic hype from bought stars (Priority: P2) — F11
Each alert shows a "suspicious" badge when most of its stars come from star-farm accounts.

**Why this priority**: StarStorm's differentiator; gives the Count-Min Sketch a second real job.

**Independent Test**: replay 12 March; hand-check 20 flagged alerts against the accounts that starred them.

**Acceptance Scenarios**:

1. **Given** more than half of an alert's stars so far in its episode come from star-farm accounts (re-checked each window while active), **When** the alert is shown, **Then** it carries the suspicious badge.
2. **Given** an account has starred 50 or more repos within the last hour (event time), **When** it stars a spiking repo, **Then** its star counts toward the suspicious share. The 50 is a setting, tuned on 10–11 March.

### User Story 5 - Check the approximations are accurate (Priority: P2) — F8
The Evaluator opens the Accuracy page and sees, for each probabilistic structure, its parameters, error against the exact result, memory and time, and error-vs-memory charts across several settings.

**Why this priority**: 15 grade points depend on it; it can be built once US1 exists.

**Independent Test**: run the accuracy job on the 12 March replay and check every structure has at least 3 parameter settings recorded with error, memory and time.

**Acceptance Scenarios**:

1. **Given** an accuracy run finished, **When** the page loads, **Then** it shows, per structure: distinct users (relative error), top-10 repos (overlap with exact), already-enriched check (false-positive rate), similar-repo search (recall@10), each with memory and time for both approximate and exact.

### User Story 6 - Search repos by meaning and find similar repos (Priority: P3) — F12
The Watcher types a phrase such as "MCP servers for databases" and gets the 10 most relevant searchable repos; each repo page lists its most similar repos.

**Why this priority**: added value beyond the core; depends on enrichment.

**Independent Test**: run 20 written queries; judge top-5 relevance by hand, and compare results with exact search (recall@10 ≥ 0.8).

**Acceptance Scenarios**:

1. **Given** at least one repo is searchable, **When** the Watcher searches, **Then** up to 10 repos are returned ranked by similarity of their text to the query, each marked "README" or "description only".
2. **Given** no searchable repo is similar, **When** the Watcher searches, **Then** an empty-result message is shown.
3. **Given** a repo page, **When** it loads, **Then** up to 10 similar repos are listed (excluding the repo itself).
4. **Given** a new repo is created with a description in its creation event, **When** the event is processed, **Then** the repo becomes searchable from its description, without any GitHub API call.
5. **Given** a description-only repo is later enriched, **When** its README is stored, **Then** its searchable text switches to the README.

### User Story 7 - Read the day's insights (Priority: P3) — F7
The Watcher (and the report) sees batch insights: peak hours by event type, how long trends last, which categories trend most, and how early StarStorm alerted compared with GitHub Trending.

**Independent Test**: after the replay, run the insights job and check each insight has a chart on the Insights page.

**Acceptance Scenarios**:

1. **Given** the replay finished, **When** the insights job runs, **Then** the Insights page shows the four insights for the replayed day.
2. **Given** a trend, **When** duration is computed, **Then** it runs from the repo's first alert until its attention falls back to its baseline.

### User Story 8 - Run on the live feed (Priority: P2) — F1, F13
The Operator switches one setting from replay to live; the same pipeline processes each new GH Archive hour as it is published, with baselines recomputed daily from the previous 2 days.

**Independent Test**: run live mode for at least 2 published hours and check windows, top 10 and alerts appear with no code change.

**Acceptance Scenarios**:

1. **Given** source = live, **When** a new hourly file is published, **Then** its events are processed and appear in the app.
2. **Given** source = replay at speed S (1x–50x), **When** it runs, **Then** one GitHub hour is replayed in 60/S minutes, in event-time order.

### Edge Cases
- A window with no star/fork events at all: Rising-now shows the last completed window with a "no activity" note, not an empty error. 
- Fewer than 10 repos with activity in a window: show only those.
- GitHub rate limit reached: enrichment pauses until reset; alerts and counts continue; READMEs arrive late.
- A repo renamed since March 2025: treated like "not found" if the old name fails; counted in the reported not-found share.
- The API or web app restarts: it reloads current state from storage; nothing is lost.
- A streaming job restarts: it resumes without losing or double-counting events.
- A README is empty or missing but the repo exists: page shows "no README"; repo is searchable by its description if it has one, otherwise excluded from search; LLM uses the description only.
- Live mode between hourly files: the app keeps the last completed results and shows "last updated: GitHub time HH:MM · next file expected ~HH:MM".
- Live mode when an hourly file is more than 30 minutes late: the app shows "GH Archive file delayed"; the producer keeps retrying; an hour that never arrives is logged and left empty, without blocking later hours.

## Requirements *(mandatory)*
### Functional Requirements
- **FR-001** (F1): The system MUST ingest events from either the live GH Archive feed or the 12 March 2025 replay at a chosen speed of 1x–50x. Source and speed MUST be set in the pipeline config before start; the web app MUST NOT change them.
- **FR-002** (F2): The system MUST exclude bot accounts (login ending in `[bot]`) and duplicate event IDs before any count.
- **FR-003** (F2): The system MUST compute, per 5-minute event-time window, events per type, stars and forks per repo, and distinct active users across all repos in the window (one number per window, not per repo), accepting events up to 10 minutes late.
- **FR-004** (F3): The system MUST produce the top-10 repos per window ranked by attention score (stars + 2 × forks from distinct non-bot users), using an approximate method, and record the exact top 10 for comparison.
- **FR-005** (F4): The system MUST open an alert when a repo meets the active spike rule (baseline: ≥ 5× baseline and ≥ 10; fixed: ≥ 20), keep one alert per spike episode updated while active, and close it after 3 consecutive non-spiking windows. Thresholds MUST be settings.
- **FR-006** (F7): The system MUST compute each repo's baseline (mean and spread of attention per 5 minutes) from the 2 days before the processed day, before streaming starts; in live mode daily.
- **FR-007** (F5): The system MUST compute each repo's attention score over the last hour, updated every 5 minutes, and queue for enrichment every repo scoring ≥ 10 or alerted.
- **FR-008** (F6): The system MUST fetch each queued repo's README, description and topics at most once, stay within the GitHub rate limit, and mark missing repos "not found".
- **FR-009** (F7): The system MUST compute the four day insights in US7.
- **FR-010** (F8): The system MUST record, for every probabilistic structure and at least 3 parameter settings, error vs exact, memory and time.
- **FR-011** (F9): The web app MUST provide six pages: Rising now, Alerts, Repo detail, Insights, Accuracy, Search; new alerts MUST appear without reload. The Alerts page MUST list newest first with active alerts on top, filterable by status, suspicious only and category. Every page MUST show a read-only badge with the active source, replay speed and the GitHub time reached (or "Live, about 1 h behind").
- **FR-012** (F10): For each alert with a README, the system SHOULD assign one category from the fixed list and a one-sentence reason; failure MUST NOT block alerts.
- **FR-013** (F11): The system SHOULD flag an alert suspicious when > 50% of its episode's stars so far come from star-farm accounts.
- **FR-014** (F12): The system SHOULD make searchable every enriched repo (by README) and every new repo whose creation event has a description (by description), and SHOULD return the top-10 searchable repos for a free-text query and the top-10 similar repos per repo, by meaning of their text, using an approximate candidate search re-ranked exactly.
- **FR-015** (F13): Live mode MUST run the same pipeline with no code change, MUST retry a late hourly file, and MUST show data freshness and delays as in the Edge Cases.
- **FR-016**: The system MUST resume after any component restart without losing or double-counting events.

### Key Entities
- **Event**: one GitHub public event (type, repo, actor, original time).
- **Window**: a 5-minute event-time interval; final once the 10-minute lateness allowance has passed its end.
- **Repo window**: one repo's counts in one window.
- **Repo**: one repository with running totals, first/last seen, peak score, enrichment status (pending / fetched / not found), README, description, topics, category, embedding and its text source (README / description only).
- **Baseline**: a repo's normal attention per 5 minutes (mean, spread) from the 2 previous days.
- **Alert**: one spike episode of one repo, from the first window that meets the spike rule until it closes: status (active / closed), start, end, duration, latest and peak score, baseline, rule used, suspicious flag, category, reason.
- **Star-farm account**: an account that starred 50 or more repos within one hour (setting).
- **Accuracy run**: one structure at one parameter setting: error, memory, time, approximate and exact.
- **Insight**: a named batch result for a time range.

## Success Criteria *(mandatory)*
### Measurable Outcomes
- **SC-001**: Each window's top 10 and alerts are visible in the app within 30 seconds of the window being finalised.
- **SC-002**: The approximate top 10 matches the exact top 10 in ≥ 9 of 10 positions-as-a-set on average over the replay.
- **SC-003**: Distinct-user counts are within 2% of exact; the already-enriched check has ≤ 1% false positives; similar-repo search has recall@10 ≥ 0.8.
- **SC-004**: The replay sustains 10x (≈ 800 events/s) on an 8 GB laptop and 50x (≈ 4,000 events/s) on a 16 GB laptop without falling behind.
- **SC-005**: Alerts include known launches of 12 March 2025 (hand-checked top-20 alerts), and the report states what share of GitHub Trending repos for 12–13 March we alerted on and how many hours earlier (if a Trending archive for that date exists).
- **SC-006**: The share of enriched repos marked "not found" is measured and reported.
- **SC-007**: Switching replay ↔ live requires changing one setting only.

## Assumptions
(Each item was agreed in ERD-01 or with Omar in the 2026-11-28 clarify session; nothing is assumed beyond them.)
- Replay day 12 March 2025; baseline days 10–11 March 2025; one 2026 day for the live demo.
- Attention score = stars + 2 × forks from distinct non-bot users.
- Enrichment threshold: attention ≥ 10 in the last hour, or alerted.
- Thresholds (5x, 10, 20, 10/hour) are initial values to be tuned on 10–11 March.
- Live mode runs about one hour behind real time (GH Archive is hourly); lower latency is out of scope.
- Search scale on the replay day: about 2k README repos plus about 10k description-only new repos per GitHub hour, so the 20k and 100k LSH tests use real data from roughly 2 and 10 replayed hours.
- Clone counts are not used: they are not public (GitHub shows them only to repo owners); forks are the public copy signal.
- Non-goals: predicting stars, LLM deciding alerts, logins, cloud deployment, automated tests for v1.

