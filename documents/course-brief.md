# Big Data Engineering — Course Project

Course 10672333 · Fall 2026 · Dr. Hamed Abdelhaq · An-Najah National University

> Markdown copy of the official brief (`Big_Data_Engineering_Course_Project_Fall2026_v2.pdf`). Team formation (section 2), the example project ideas (section 5) and the proposal format (section 7) are left out because they no longer apply to us. If this copy and the PDF disagree, the PDF wins.

The project is worth 20% of the final grade. Teams have 3–4 students. The final submission is due on **Monday, 14 December 2026, 23:59**.

## 1. Overview

Each team designs and implements an end-to-end big data system on a problem of its choice. Any domain is acceptable, provided the project meets two conditions. First, it must answer a question that matters to someone: an operator who needs an alert, an analyst who needs a trend, or a user who needs a recommendation. Second, it must be a complete pipeline in which data is ingested, moved through a message broker, processed by Spark in streaming and batch modes, stored, and finally queried and visualised.

A good project is judged less by the size of its dataset than by how clearly the team can show that each component is necessary, works at scale, and produces a measurable result.

## 3. Technical requirements

Every project must use the following components. The pipeline must show clearly where each one sits and what it contributes.

### 3.1 Apache Spark (mandatory)

- **Spark SQL / DataFrames** for structured processing: cleaning, joins, aggregations and analytical queries over the stored data.
- **Structured Streaming** for real-time or near-real-time processing. At least one streaming query must read from Kafka and perform a stateful operation, for example a windowed aggregation with a watermark (Learning Spark 2.0, Ch. 8).

### 3.2 Apache Kafka (mandatory)

Kafka is the message broker between the data source and Spark.

### 3.3 Probabilistic data structure (mandatory)

Apply at least one of the probabilistic data structures studied in the course where it solves a real scalability problem in your pipeline:

- **Bloom filter:** set membership with no false negatives, e.g. "have we seen this event ID before?"
- **Locality-Sensitive Hashing** (MinHash / random projections): finding near-duplicate or similar items without comparing every pair.
- **Count-Min Sketch:** approximate frequencies and heavy hitters.
- **HyperLogLog:** approximate count of distinct elements.

Spark's built-in versions may be used (`approx_count_distinct`, `df.stat.bloomFilter`, `df.stat.countMinSketch`, `MinHashLSH`), or the team may implement its own. In either case the report must **justify the parameters** (e.g. number of hash functions, sketch width, target error) and **compare the approximate result with the exact one, reporting the error, the memory used and the running time**.

### 3.4 Storage and output

- Store processed data in **MongoDB**, and query it for insights and visualised results.
- Present the results as a dashboard, a set of charts, or a notebook of analytical queries that answers the question stated in the proposal.

## 4. Reference architecture

Teams may extend it, but every stage must be present.

1. **Source:** a live API, or a static dataset replayed at a controlled rate to imitate a stream.
2. **Producer → Kafka topic:** a script serialises each record (JSON or Avro) and publishes it with a timestamp.
3. **Spark Structured Streaming:** parses the records, applies transformations, windowed aggregations and the probabilistic data structure.
4. **Sink:** results are written to MongoDB.
5. **Insight extraction and visualisation:** batch queries over the stored data produce the final insights.

Replaying a static dataset into Kafka at a controlled rate is fully acceptable, as long as the streaming part of the pipeline is real.

## 6. Timeline and deliverables

| Milestone | Date | What to submit |
|---|---|---|
| Progress check | Week 13 (6–10 Dec) | In class, about 5 minutes per team: data flowing from Kafka into Spark. |
| Final submission | Mon 14 Dec 2026, 23:59 | Public code repository (link in the sheet), final report (PDF), and a demo video of at most 5 minutes. |
| Presentation and live demo | Weeks 14 and 15 (13–24 Dec) | 15-minute presentation and 10 minutes of questions; every member presents. |

## 8. Final submission

### 8.1 Code repository

- A **public** Git repository with **commits from every member**.
- A README with the steps needed to run the system, e.g. a `docker-compose.yml` for Kafka and the commands that start the producer and the Spark jobs.
- A small sample of the data, or a script that downloads it.

### 8.2 Final report (6–10 pages)

1. Introduction: the problem, the data, and the questions answered.
2. System architecture: a diagram of the pipeline and a description of each component.
3. Implementation: the Kafka setup, the streaming and batch Spark jobs, and the storage design.
4. Probabilistic data structure: parameters, and a comparison with the exact computation (error, memory, time).
5. Results: the insights obtained, with charts or tables.
6. Challenges and limitations, and what the team would do with more time.
7. Contribution statement: the work done by each member.

## 9. Grading

| Criterion | Points (of 100) |
|---|---|
| One-page proposal: clarity and feasibility | 5 |
| Complete end-to-end pipeline and Kafka integration | 15 |
| Spark SQL processing and analytical queries | 10 |
| Structured Streaming: correct windowing, watermarking and sinks | 15 |
| Probabilistic data structure: meaningful use and evaluation against the exact result | 15 |
| Results, visualisation and insight | 10 |
| Final report and code quality | 10 |
| Presentation, live demo and answers to questions | 20 |

Grades are given per team and may be adjusted for individual members according to the contribution statement, the commit history, and each member's answers during the presentation.

## 10. Rules

- Every member must be able to explain any part of the code and design.
- Code, text or data taken from other sources must be cited. AI assistants may be used, but their use must be acknowledged in the report.
- Late submissions are not accepted unless agreed with the instructor before the deadline.
