# Tributary: plan

A self-hostable streaming data platform with an analytics agent whose answers
are measured, not claimed. `docker compose up` brings up Kafka, a Spark
Structured Streaming ingest job, a PostgreSQL warehouse modelled with dbt,
an Apache Iceberg copy of the raw events on S3-compatible object storage
queried through Trino, Airflow orchestration with data-quality checks, and a
FastAPI serving layer.
On top sits a text-to-SQL agent that answers questions about the warehouse,
is graded on a public benchmark (BIRD Mini-Dev, PostgreSQL dialect, execution
accuracy) and is guarded against unsafe queries at the SQL-AST and database
level.

## Goal

**Problem.** Teams that collect event data want two things that rarely ship
together: a pipeline they can trust (no lost or duplicated events, checked
freshness and quality) and a way for non-SQL users to ask questions of the
result. Text-to-SQL products exist, but most sit on top of an unknown
warehouse, report accuracy from a slide deck, and treat "the model wrote
`DELETE`" as somebody else's problem. Vanna, the best known open-source
option, was archived in early 2026; Wren AI remains, built around a hosted
semantic layer. Nothing small, self-hostable and *measured* fills the gap
between "a Kafka tutorial" and "an enterprise BI product".

**Users.**
- Small engineering or analytics teams who already have an event stream and a
  Postgres box, and want a reference pipeline plus a question-answering API
  they can audit.
- Data engineers who want a complete, runnable example of the modern batch +
  streaming stack (Kafka, Spark, dbt, Airflow) with tests, not slides.
- Anyone building a text-to-SQL agent who wants a harness that grades it on
  BIRD Mini-Dev in PostgreSQL, with corrected labels, for a few dollars.

**The demo data is real.** The default source is the public Wikimedia
EventStreams feed of edits to every Wikipedia (`recentchange`): a genuine,
bursty, multi-language event stream with bots, reverts and late events. A
captured sample ships in the repo so everything is reproducible offline;
`--live` switches the producer to the real stream.

**What makes it impressive.**
1. **The hard part, named: trustworthy answers.** The agent's headline number
   is execution accuracy on BIRD Mini-Dev (500 questions, 11 databases,
   PostgreSQL dialect), reported on both the official labels and the
   corrected labels from the VLDB 2026 annotation-error study, with per-cost
   and per-latency figures, ablations (schema linking, execution-feedback
   repair, voting) and a 100%-or-fail safety suite. Every number comes from
   `make eval` and is recorded with its cost in RESULTS.md.
2. **A pipeline whose correctness is tested under failure.** `make bench`
   produces events with known ids, kills the Spark job and the broker
   mid-stream, restarts them, and asserts zero loss and zero duplicates in the
   warehouse, while measuring end-to-end latency and throughput. The
   throughput run is repeated at 1, 3 and 6 partitions and names the stage
   that caps each one. The same events land in an Iceberg table, and the
   same queries are timed on PostgreSQL and on Trino over Iceberg, with the
   effect of hour partitioning measured rather than assumed.
3. **Answers carry provenance.** Each answer says which marts it read, when
   they were last refreshed, and whether their quality checks passed. Stale or
   failing tables are flagged in the answer, not hidden.
4. **It ships.** One Compose file, one pip package with a CLI
   (`tributary ask "..."`), typed code, CI, structured logs, read-only
   database roles, no secrets in the repo.

## Architecture

### Components

| Component | Directory | Technology | Role |
|---|---|---|---|
| Producer | `tributary/ingest/producer.py` | `confluent-kafka` (idempotent producer) | Replays the committed sample at a configurable rate, or reads the live Wikimedia SSE stream (User-Agent set, canary events dropped, resume with `Last-Event-ID`). Keys messages by the event's UUID. |
| Broker | `compose.yaml` | Apache Kafka 4.2 (KRaft, single node) | Topic `wiki.recentchange`, 3 partitions by default (`TRIBUTARY_TOPIC_PARTITIONS`). |
| Stream job | `tributary/stream/job.py` | PySpark 4.1 Structured Streaming (`local[N]`, N matched to the topic's partitions) | One Spark application, two streaming queries over the same Kafka source, each with its own checkpoint. **Warehouse query:** explicit JSON schema, event-time watermark, `dropDuplicatesWithinWatermark` on the event UUID, `foreachBatch` sink into `raw.recentchange` with `COPY` + `ON CONFLICT DO NOTHING`. **Lake query:** the same parse and dedup, written with Iceberg's native streaming sink to `lake.raw.recentchange`. |
| Object store | `compose.yaml`, `docker/minio/` | MinIO (built from its last tagged release, see Risks) | Bucket `lake` holding the Iceberg data and metadata files. S3 endpoint, keys and path-style access come from env, so any S3-compatible store can replace it. |
| Lakehouse table | `tributary/stream/lake.py` | Apache Iceberg 1.11 (`iceberg-spark-runtime-4.1_2.13`), Parquet, JDBC catalog in PostgreSQL | `lake.raw.recentchange`, format v2, partitioned by `hours(event_ts)`. The catalog is a schema in the existing PostgreSQL, so no extra service is needed for metadata. |
| Query engine | `docker/trino/` | Trino 484 (single node) | Catalogs `iceberg` (same JDBC catalog, S3 file IO on MinIO) and `postgresql` (the warehouse, read-only role). Used for the query-engine comparison and for federated queries that join lake events with warehouse marts. The agent does not use it. |
| Warehouse | `warehouse/` | PostgreSQL 17, dbt-core 1.12, dbt-postgres | Schemas `raw` → `staging` → `marts` (`fct_edits`, `dim_wiki`, `dim_page`, `agg_edits_hourly`, `agg_editor_activity`). dbt tests plus custom freshness and volume-anomaly tests. `manifest.json` + `catalog.json` are the agent's source of truth for table and column descriptions. |
| Orchestration | `orchestration/dags/` | Apache Airflow 3.3 (LocalExecutor) | `warehouse_refresh` (dbt run → dbt test → quality checks → publish catalog) on an asset schedule; `lake_maintenance` (Trino's Iceberg `optimize` on closed hours, `expire_snapshots`, `remove_orphan_files`) hourly when the `lakehouse` profile is up; `ops.quality_runs` records every check, including a Postgres-vs-Iceberg row-count reconciliation per closed hour. |
| Serving | `tributary/api/` | FastAPI, structlog, psycopg 3 | `/health`, `/catalog`, `/freshness`, `/sql` (guarded raw SQL), `/query` (question → SQL → rows → answer with provenance). API-key auth, request ids, per-key rate limit, Prometheus `/metrics`. |
| Agent | `tributary/agent/` | Anthropic SDK (`claude-opus-5-5` default), Ollama fallback, Fake provider for tests | `catalog.py` (schema + descriptions + FK graph + value index), `linker.py` (schema linking), `guard.py` (AST policy), `planner.py` (structured-output SQL draft + repair loop), `answer.py` (rows → answer + provenance). |
| CLI | `tributary/cli.py` | Typer | `tributary ask`, `sql`, `catalog`, `eval`, `bench`, `produce`. |
| Evaluation | `eval/` | pytest-style harness, sqlglot | BIRD Mini-Dev loader, execution-accuracy scorer, corrected-label track, schema-linking scorer, guard suite, cost ledger. |
| Benchmarks | `bench/` | Compose + Python driver | Fault-injection ingest benchmark and latency/throughput measurement. |

### Data flow

```mermaid
flowchart LR
    subgraph Source
        W[Wikimedia EventStreams<br/>recentchange SSE]
        S[(Committed sample<br/>recentchange.jsonl.gz)]
        P[Producer]
    end
    W -. live .-> P
    S -- replay --> P
    P -->|key = event UUID<br/>idempotent| K[(Kafka 4.2<br/>wiki.recentchange)]
    K --> SJ[Spark Structured Streaming<br/>watermark + dedup<br/>foreachBatch upsert]
    SJ --> RAW[(PostgreSQL<br/>raw.recentchange)]
    RAW --> DBT[dbt<br/>staging → marts<br/>tests]
    AF[Airflow 3<br/>warehouse_refresh DAG] -->|runs| DBT
    DBT --> MARTS[(marts.*)]
    DBT --> CAT[manifest + catalog json]
    AF --> QR[(ops.quality_runs)]
    SJ -->|Iceberg streaming sink| ICE[(Iceberg on MinIO<br/>lake.raw.recentchange<br/>partitioned by hour)]
    JC[(JDBC catalog<br/>in PostgreSQL)] -.-> ICE
    ICE --> TR[Trino<br/>iceberg + postgresql catalogs]
    MARTS -.-> TR
    AF -->|compaction, snapshot expiry| ICE
    subgraph Agent
        C[Catalog<br/>schema, docs, FK graph, values]
        Q[Question] --> L[Schema linker]
        C --> L
        L --> PL[Planner<br/>Claude structured output]
        PL --> G[Guard<br/>sqlglot AST policy]
        A[Answer + provenance]
    end
    CAT --> C
    G -->|read-only role<br/>timeout, row cap| MARTS
    MARTS -->|error| PL
    MARTS -->|rows| A
    QR --> A
    A --> API[FastAPI /query]
    A --> CLI[tributary ask]
    subgraph Evaluation
        B[(BIRD Mini-Dev<br/>PostgreSQL, 11 DBs)] --> E[make eval<br/>execution accuracy]
    end
    PL -.-> E
```

### The agent's query path

1. `Catalog.load()` reads dbt's `manifest.json` and `catalog.json` (or, for a
   plain database such as a BIRD schema, `information_schema` plus the
   benchmark's column-description CSVs) into tables, columns, types,
   descriptions, foreign keys and a small index of distinct values for
   low-cardinality text columns.
2. `link_schema(question, catalog, k)` returns the subset of tables and
   columns the planner should see. Baselines: `full` (everything) and `bm25`
   (lexical). The `core` strategy adds value matching and join-path
   expansion so the subset is connected.
3. `Planner.draft()` calls the model with a cached system prefix (dialect
   rules, the linked schema rendered as DDL with descriptions) and a user
   turn holding the question, optionally preceded by up to k worked examples
   (dbt `meta.examples`, chosen by BM25 against the question) and the stored
   values the question names (literal matching against the value index); the
   per-question blocks stay out of the system prompt so its cache still hits.
   It uses structured output
   (`SQLDraft{sql, tables, assumptions, confidence}`), adaptive thinking and
   the fallback setting enabled.
4. `Guard.check(sql)` parses with sqlglot (PostgreSQL dialect) and rejects
   anything that is not a single `SELECT`/CTE, references schemas outside the
   allowlist, calls a blocked function (`pg_sleep`, `dblink`, `lo_*`, ...),
   or exceeds an `EXPLAIN` cost ceiling; it then injects `LIMIT` if missing.
5. Execution runs as the `tributary_reader` role with
   `default_transaction_read_only = on`, a statement timeout and a row cap.
   A database error is fed back to the planner for at most two repairs.
6. `answer.compose()` turns rows into a short answer and attaches the SQL,
   the tables read, each table's last refresh and its latest quality status.

### Key design decisions

| Decision | Chosen | Alternatives considered | Why |
|---|---|---|---|
| Warehouse engine | PostgreSQL 17 | DuckDB (fast analytics, single file); ClickHouse (columnar) | BIRD Mini-Dev ships PostgreSQL gold queries, so the benchmark and the product share one dialect and one guard. Postgres also hosts Airflow's metadata and supports concurrent writers. The cost is slower large scans; the demo scale (millions of rows) is fine, and the plan records this as a known limit. |
| Streaming engine | Spark Structured Streaming in local mode | A plain Python consumer; Kafka Streams; Flink | Spark is a target skill and gives watermarks, stateful dedup and checkpoint recovery for free. Local mode in one container keeps Compose light; the job is written against the same API a cluster would use. A Python consumer would be simpler but would re-implement exactly these semantics by hand. |
| Exactly-once | Idempotent sink keyed by the event UUID, plus Kafka idempotent producer and Spark checkpoints | Kafka transactions end to end | Transactions do not reach PostgreSQL; an idempotent `ON CONFLICT DO NOTHING` sink gives effectively-once delivery that survives any crash point, and the fault-injection benchmark proves it instead of asserting it. |
| Lakehouse layer | Raw events also written as an Iceberg table (Parquet) on object storage | Delta Lake; Hudi; Parquet files without a table format | Iceberg has hidden partitioning (`hours(event_ts)` without a derived column, so queries filtering on the timestamp prune), snapshot isolation, and first-class support in both Spark and Trino. Plain Parquet would leave commits, schema evolution and pruning metadata to hand-written code. Delta's Trino support is good too, but Iceberg is the engine-neutral choice. |
| Writing two sinks | Two streaming queries in one Spark application, separate checkpoints; Iceberg's native streaming sink for the lake | One `foreachBatch` that writes both | Iceberg's streaming sink records the query id and batch id in each snapshot and skips a batch it has already committed, so a replayed micro-batch does not duplicate rows. A dual write inside one `foreachBatch` would need `MERGE INTO` on the event id to stay idempotent (a full-table join per batch) and would couple the two sinks' failures. The cost is reading Kafka twice; the bench measures it. |
| Iceberg catalog | JDBC catalog stored in the existing PostgreSQL | Iceberg REST catalog (Polaris, Lakekeeper); Hive Metastore; Nessie | Spark and Trino both support the JDBC catalog, and it adds no service: commits are row updates under PostgreSQL's transactions. A REST catalog is the production direction (credential vending, multi-engine governance) and is noted in the roadmap. |
| Query engine | Trino over Iceberg and PostgreSQL | Spark SQL (Thrift server); DuckDB with the Iceberg extension | Trino is what data platform teams run for interactive SQL over a lake, and its connectors make the Postgres-vs-lake comparison and federated joins possible from one SQL endpoint. DuckDB would be faster on one box but has no PostgreSQL-catalog federation story at the same level, and Spark SQL's start-up latency is a poor fit for interactive queries. |
| Agent's engine | PostgreSQL only; Trino is not exposed to the agent | Let the agent choose an engine | One dialect keeps the guard, the benchmark and the product aligned. A Trino dialect for the guard is a stretch goal (see Milestones). |
| Transform layer | dbt-core 1.12 with dbt-postgres | Spark SQL batch jobs; hand-written SQL in Airflow tasks | dbt gives tests, docs and lineage as data; the agent reads the manifest and catalog directly, so column descriptions written once serve both humans and the model. dbt Fusion (2.0) is still pre-release and was not chosen. |
| Orchestrator | Airflow 3.3 with assets and the Task SDK | Dagster; Prefect; cron | Airflow is the posting keyword and 3.x assets map cleanly onto "refresh when raw data changed". |
| Data quality | dbt tests plus two custom tests (freshness, volume z-score), results persisted to `ops.quality_runs` | Great Expectations; Soda Core | Both frameworks add a second DSL and a service; the checks needed here are a few SQL statements, and persisting results to a table is what makes provenance possible. |
| Agent model | `claude-opus-5-5` default, pluggable provider (`anthropic`, `ollama`, `fake`) | A fine-tuned open text-to-SQL model | A general model plus good grounding is the realistic production choice; Ollama (`qwen2.5-coder`) keeps the offline path alive and gives a second column in the results table. |
| Safety | Defence in depth: AST policy, read-only role, statement timeout, row cap, schema allowlist | Prompt instructions only; regex deny-list | Regexes miss comments, CTEs and function calls; the AST policy is testable against an adversarial suite and the database role catches whatever the parser misses. |
| Benchmark | BIRD Mini-Dev (PostgreSQL), official and corrected labels | Spider 1.0 (SQLite, saturated); Spider 2.0 (BigQuery/Snowflake accounts) | Mini-Dev is the only major benchmark with PostgreSQL gold, is small enough to run for dollars, and has a published corrected label set, so the label-noise problem (52.8% error rate reported) can be measured rather than ignored. |
| Schema linking | A pluggable strategy with measured baselines | Always send the full schema | Full schema is the baseline and often wins on small databases; linking is what scales to real warehouses, and the eval shows exactly when it helps or hurts. |
| Demo source | Wikimedia `recentchange`, committed sample by default | Synthetic e-commerce generator | Real data has the warts (bots, bursts, Unicode, late events) that make the pipeline worth testing. The sample keeps `comment` text out (CC BY-SA) and keeps factual fields only. |

### Repository layout

```
tributary/            package: ingest/, stream/, agent/, api/, cli.py, config.py, logging.py
warehouse/            dbt project (models, tests, macros, seeds)
orchestration/dags/   Airflow DAGs
eval/                 benchmark loaders, scorers, recorded fixtures, results
bench/                ingest fault-injection, scaling and query-engine benchmarks
data/sample/          captured recentchange sample (gzip JSONL)
docker/               Dockerfiles (app, spark, airflow, minio) and Trino catalog config
docs/                 architecture notes, screenshots, demo GIF
tests/                unit and integration tests
compose.yaml, Makefile, pyproject.toml, RESULTS.md, RELEASE.md
```

## Evaluation

### Datasets

| Dataset | Size | Dialect | Licence | Use |
|---|---|---|---|---|
| BIRD Mini-Dev, official (`birdsql/bird_mini_dev`, the 2025-07-04 release's `mini_dev_pg` file; databases from `minidev.zip`: SQLite files, description CSVs and the `BIRD_dev.sql` PostgreSQL dump) | 500 questions, 11 databases; 148 simple, 250 moderate, 102 challenging | PostgreSQL | CC BY-SA 4.0 | Headline execution accuracy. `make bird` downloads and loads the databases (never committed); the two question files and the derived catalogs are committed (under 1 MB) so the replayed eval and `make eval-link` run offline. If the PostgreSQL dump is unavailable, the loader converts the SQLite databases and verifies every gold query executes. |
| BIRD Mini-Dev, corrected (`uiuc-kang-lab/text_to_sql_benchmarks`, `arcwise_plat_sql_only_with_diff.json`) | 498 questions, same databases; 449 kept after verification | SQLite gold, transpiled to PostgreSQL with sqlglot and verified by running on both engines | CC BY-SA 4.0 | Second track. Items whose transpiled gold fails on either engine or returns different rows are dropped and counted by reason. |
| Guard suite (`eval/guard/`) | 119 unsafe statements (DML, DDL, `pg_sleep`, `COPY`, `dblink`, stacked statements, comment tricks, `information_schema` probes, field notation) + the warehouse's 40 gold queries and BIRD's 500 official and 449 corrected gold queries as the benign sets | PostgreSQL | repo | Safety: block rate and false-block rate. |
| Ingest benchmark | 50,000 sample events with known ids | n/a | derived from Wikimedia data (factual fields only) | Exactly-once and latency under fault injection. |
| Query benchmark (`bench/queries/`) | 10 analytical queries over the raw events, run on the sample scaled to 1M and 20M rows: copy *i* of the 50,000 events is shifted by *i* times the sample's time span and gets ids `uuid5(i, original id)`, so the distributions are real and the volume is synthetic (the sample spans 36 min 19 s of event time, so 1M rows are about 12 event hours and 20M about 10 event days) | PostgreSQL and Trino | derived from Wikimedia data (factual fields only), generated on demand, never committed | Postgres vs Trino-over-Iceberg latency and the partition-pruning effect. |
| Warehouse question set (`eval/warehouse_questions.yaml`) | 40 questions about the demo marts with hand-checked SQL | PostgreSQL | repo | Sanity check that the product works on its own data; also the demo script. |

### Metrics and how each number is measured

| Number | Metric | Command | Method |
|---|---|---|---|
| Execution accuracy (EX) | Fraction of questions whose predicted SQL returns the same set of rows as the gold SQL, values compared as the database driver returned them (BIRD's `calculate_ex`: order and duplicates ignored, column order and value types count), with a Wilson 95% interval; a type-blind "lenient" count beside it | `make eval` | Both queries run on the same database as a read-only role with a 30 s timeout. Every live pair is also graded by the official `calculate_ex`, compiled from the pinned upstream `evaluation_ex.py`, and disagreements are reported; `make bird` does the same on the 449 corrected-vs-official gold pairs. Reported per difficulty, per track (official, corrected) and per variant. |
| Ablations | EX for a linker (`full`, `bm25-k4`, `core`) plus any of value hints (`+v`), three worked examples (`+f`), the answer-every-question rule (`+a`) and a vote over three draws by result (`+n3`), each read with and without repairs | `make eval VARIANTS=full+v+f+a,...` | Same harness; each variant's cost and p50/p95 model time per question are logged from `usage` in the API response, and each variant is compared with `full` on the same questions (exact McNemar test on the questions only one of them gets right). |
| Model comparison | EX for `claude-haiku-5-5` (all variants), `claude-opus-5-5` (best variant, 200-question stratified subset), Ollama `qwen2.5-coder:7b` (best variant, hardware permitting) | `make eval MODEL=...` | Same harness. |
| Schema-linking quality | Table recall@k, share of questions with every gold table linked, and precision against gold tables (parsed from gold SQL with sqlglot) | `make eval-link` | Offline, no model calls, committed catalogs; runs in CI. |
| Guard | Block rate on the unsafe suite (must be 100%); false-block rate on 500 gold queries (target 0%) | `make eval-guard` | Offline; runs in CI. |
| Exactly-once | Events produced vs distinct rows in `raw.recentchange` after killing and restarting the Spark job and the broker mid-stream (3 crash points, 3 repetitions) | `make bench` | Compose on a 4-vCPU machine; duplicates and losses must be 0. |
| Latency and throughput | End-to-end p50/p95 from produce time to warehouse insert time; sustained events/s at steady state | `make bench` | Same run, timestamps stamped by the producer and the sink. |
| Throughput scaling | Sustained events/s and end-to-end p95 at 1, 3 and 6 topic partitions, with Spark matched (`local[P]`, one task per Kafka partition, `spark.sql.shuffle.partitions = P`, P sink connections) | `make bench-scale` | For each P the topic is recreated and the job restarted from an empty checkpoint. An open-loop producer offers a stepped rate (each step 90 s); the sustained rate is the highest step at which consumer lag (latest offsets minus the offsets in Spark's `StreamingQueryProgress`) stops growing over the step's last 60 s. p95 latency is measured in a separate 3-minute run at 80% of that rate. Three repetitions, median reported, `nproc` and Compose CPU and memory limits recorded. |
| Bottleneck attribution | Which stage caps throughput at each P: broker, Spark micro-batch, or the PostgreSQL sink | `make bench-scale` | Each stage's ceiling is measured on its own at the same P: the broker with Kafka's `kafka-consumer-perf-test`; Spark with the `noop` sink (Kafka read, parse, dedup, no write); the sink by replaying the recorded batch sizes as `COPY` + `ON CONFLICT` from P connections. The full pipeline's rate is compared with the three ceilings, and the attribution is checked against `StreamingQueryProgress.durationMs` (time in `addBatch`, with the sink's own timer inside `foreachBatch`, vs `latestOffset`, `queryPlanning`, `walCommit`), per-container CPU from `docker stats` and PostgreSQL wait events from `pg_stat_activity` sampled each second. One extra row at P = 3 runs with the Iceberg query enabled to show what the second sink costs. |
| Query-engine latency | Median and p95 wall-clock per query and engine, at 1M and 20M rows | `make bench-query SCALE=...` | Both stores are loaded from the same generated DataFrame in one Spark batch job (the ingest path is measured separately), then the Iceberg table is compacted. Engines: PostgreSQL directly (primary key plus a BRIN index on `event_ts`, its counterpart to pruning), Trino over the `postgresql` catalog, and Trino over Iceberg. The queries are written once in SQL both dialects accept, with a dialect variant only where a function differs (percentiles). Every engine's result must match PostgreSQL's (row multiset, float tolerance 1e-9) before its timing counts. One discarded warm-up, 10 measured runs, plus one run per query after stopping the engine's containers, dropping the host's page cache (`sudo -n`, where allowed; recorded either way) and starting them again, reported separately as "cold". Each engine runs alone with the stream job stopped and no CPU limit, so the one being timed has all the cores; PostgreSQL gets 4 GB and Trino 3 GB plus MinIO 1 GB (`bench/compose.query.yaml`), and the settings are recorded. |
| Partition pruning | For the hour-window queries: latency, data files read and physical bytes read on the table partitioned by `hours(event_ts)` vs an unpartitioned copy of the same rows (Trino CTAS), and vs the uncompacted streaming layout | `make bench-query` | Files and bytes come from Trino's query statistics (`EXPLAIN ANALYZE` and the client's `stats`); PostgreSQL's blocks read from `EXPLAIN (ANALYZE, BUFFERS)` are reported beside them. |
| Freshness and quality | Share of `warehouse_refresh` runs with all checks passing over the bench run; freshness lag p95 | `make bench` | Read from `ops.quality_runs`. |
| Cost | Dollars per question per variant, from token usage and the published price list | `make eval` | Written next to each EX figure in RESULTS.md. |

### Baselines and reference points

- The zero-shot `full` schema variant with no repair is the baseline every
  other variant must beat or explain.
- Published Mini-Dev leaderboard figures are SQLite results from 2024-era
  models and are cited as context, not as a comparison row.
- Label noise is handled by reporting both tracks; the delta between them is
  itself a result.

### Cost plan

Haiku 5.5 at $0.10/$0.50 per million tokens with a cached schema prefix:
about $0.40 per 500-question variant, roughly $3 for the full ablation grid.
One Opus 5.5 pass on the 200-question subset: about $7. Total under $12.
The ingest, scaling and query-engine benchmarks make no model calls. If
no key is available the harness runs on real local-model recordings
through Ollama (the model named in RESULTS.md), RESULTS.md lists the Claude
commands and their cost under "To measure", and a definition of done that
names Claude recordings is met by the local model's; no milestone waits on
a key.

## Release

**How users get it.**
- `pip install tributary-platform` gives the CLI and the agent (the name
  `tributary` is taken on PyPI by an unrelated project, so the distribution
  is `tributary-platform`; the import name and the command stay `tributary`);
  `tributary ask` works against any PostgreSQL URL plus a dbt manifest, and
  against a running Tributary API.
- `git clone` + `docker compose up` brings up the platform with the sample
  data flowing within two minutes, including MinIO and the Iceberg sink;
  profile `lakehouse` adds Trino (about 2 GB of heap, so it is opt-in),
  profile `airflow` adds the scheduler and web UI, profile `bird` loads the
  benchmark databases.
- GitHub Container Registry images for the API and the Spark job
  (`tributary-api`, `tributary-stream`; linux/amd64 and arm64), built on
  tags by `images.yml`.

**What the maintainer must provide.**
- `ANTHROPIC_API_KEY` as a repository secret: enables the `Live` workflow (run by hand;
  every step skipped without it).
- PyPI trusted publishing for the `tributary-platform` project, bound to
  `release.yml` and the `pypi` environment (or a `PYPI_API_TOKEN` secret in
  that environment) before the first tag; the publish jobs are guarded by
  `if: startsWith(github.ref, 'refs/tags/v')`, and a run by hand on a branch
  is a dry run that builds and checks everything and publishes nothing.
- GHCR needs no secret beyond the default `GITHUB_TOKEN` with `packages:
  write`.
- No hosted platform: it needs a broker and a JVM, so the README demo is a
  GIF of `docker compose up` followed by `tributary ask`. The showcase (M15)
  is a static explorer of committed recordings on the repository's own
  GitHub Pages, deployed by `pages.yml` with `GITHUB_TOKEN` alone. The
  repository is public; the maintainer sets Pages to deploy from GitHub Actions
  once (Settings → Pages → Source; RELEASE.md, "Once, before the first
  release", step 5). The workflow skips if the repository is ever
  made private.

RELEASE.md carries the exact steps.

## Risks

| Risk | Mitigation |
|---|---|
| CI cannot run Kafka + Spark + Postgres + Airflow quickly | Unit tests mock everything; one integration job uses Compose with the `platform` profile only (no Airflow) and a 5,000-event replay; Airflow DAGs are tested with `dag.test()` against Postgres only. |
| BIRD PostgreSQL dump is distributed through a Google Drive package that may be rate-limited | Loader prefers the Hugging Face files; fallback converts the SQLite databases to PostgreSQL and verifies each gold query executes; the loader caches under `~/.cache/tributary`. |
| Label noise makes EX hard to interpret | Two tracks (official, corrected) reported side by side; item-level diffs kept in `eval/results/`. |
| sqlglot cannot parse some valid PostgreSQL | The guard fails closed (unparseable = blocked) and the false-block rate on 500 gold queries measures the cost of that choice. |
| Spark local mode on a 4-vCPU box starves Postgres | Trigger interval and `maxOffsetsPerTrigger` are configurable; the bench records the settings used. |
| At P = 6 on a 4-vCPU machine Spark has more tasks than cores, so the scaling curve may flatten for reasons that have nothing to do with Kafka | That is reported as the finding it is: `nproc` and per-container CPU are recorded, and the attribution says "CPU-bound in Spark" when the `noop` ceiling stops rising with P. If a larger machine is available, the run is repeated there and both are reported. |
| MinIO's upstream repository was archived in April 2026 and `minio/minio` is no longer on Docker Hub (checked 2026-10-16; last release `RELEASE.2025-10-15T17-29-55Z`) | `docker/minio/Dockerfile` builds that tagged release from source in a multi-stage build, so the image is reproducible and pinned. The store is reached only through S3 settings (endpoint, keys, path-style), and the M2 integration test runs against whichever store is configured, so swapping to SeaweedFS (Apache 2.0, active) is a config change. The swap is made if the source build fails or a security issue appears. |
| Iceberg streaming writes produce many small files (one or more per partition per micro-batch) | `lake_maintenance` compacts closed hours with `optimize` and expires snapshots; the query comparison reports file counts and latency before and after compaction. Snapshot retention stays well above any restart window (Trino's default is 7 days): the streaming sink finds its last committed batch by walking the current snapshot's ancestors, so expiring a recent ancestor would let a replayed micro-batch commit twice. The fault-injection bench runs with maintenance enabled to check this. |
| Trino plus Spark plus Kafka plus Postgres exceed a laptop's memory | Trino is in the `lakehouse` profile with a fixed heap; Compose sets memory limits per service, and RESULTS.md records them with every benchmark. |
| PyPI `pyspark` version drifts from the `apache/spark` image | The Spark job container is built from the `apache/spark:4.1.x-python3` image and pins the matching `pyspark`; the rest of the package never imports pyspark. |
| Wikimedia stream terms (small-scale tools only) | Live mode is opt-in, sets a descriptive User-Agent, reconnects with backoff, and is never used in CI. |
| Model cost or key unavailable | Fake provider with recorded responses for CI; live evals sized to under $12 total; cost printed per run. |
| Provider API drift | Single `provider.py` boundary; integration test pinned to the SDK version in `pyproject.toml`. |

## Evolution round 1

All eight milestones are merged. Before calling the project finished I re-ran
everything that runs without the full stack, and probed the three places the
results left a claim weaker than it reads.

**What I ran (4 vCPU, 15 GB, Java 17, PostgreSQL 17 from `compose.yaml`).**

| Command | Result |
|---|---|
| `make check` | 1315 passed, 7 expected failures (the `core` linker's contract), 86 s |
| `make eval-guard` | 119 / 119 blocked; 0 / 40, 0 / 500 and 0 / 449 gold queries blocked |
| `make eval-link` | bm25 k = 4: recall 0.927, every gold table found for 82.0% |
| `make eval` (replay) | matches the recorded run verdict for verdict: `full` 21 / 50, `bm25-k4` 21 / 50, `full+a` 25 / 50, `full+v+f+a` 26 / 50 (corrected 18, 17, 22, 26 of 45) |
| `tributary sample load && make dbt && make test-warehouse` | 32 passed; dbt 57 / 57 |
| `tributary warehouse refresh && make eval-warehouse` | 25 / 40, as recorded |
| `tributary sql "SELECT repeat('x', 200000000)"` | admitted; one row; the client peaked at 1.64 GB of memory against 77 MB for an ordinary query |
| `tributary sql "SELECT w.row_to_json FROM marts.dim_wiki w LIMIT 1"` (also `w.pg_typeof`) | admitted and executed: to the guard `row_to_json` is a column, to PostgreSQL it is the call `row_to_json(w)` |

`make bench`, `make bench-scale` and `make bench-query` (about five hours
together) were not re-run; their committed raw output still renders
RESULTS.md's tables (`make check` tests that).

**What the evidence says.**

1. **Every guard bypass so far was found by a person reading the code.** The
   suite says 119 / 119, but the three real bypasses (field notation `(x).f`
   in M3, `p.pg_terminate_backend` over a FROM function in M8, the rebound
   alias in M8's review) are one class: sqlglot and PostgreSQL read the same
   text differently. A fourth member of the class is admitted today
   (`w.row_to_json` over a mart). In stock PostgreSQL only about 25
   one-argument functions accept a whole row and none I know of has side effects, but
   "none I know of" is the kind of claim this project exists to replace with
   a count. A probe showed PostgreSQL will name the functions a statement
   resolves to without running it: create a temporary view over the
   statement in a transaction that is rolled back and read the function ids
   out of `pg_rewrite.ev_action`.
2. **The default variant was chosen on the questions it is reported on.**
   `full+v+f+a` against `full` is +8 −3 (p = 0.23) on the official track and
   +13 −5 (p = 0.10) on the corrected one, on the same 50 questions that
   picked it. Value hints and examples on top of `+a` are a net +1 and +4
   with 7 losses each. Nothing here separates a real gain from selection.
3. **The pipeline's one known silent-loss path is still open.** The parser
   accepts an event stamped up to a day ahead of its Kafka record, the
   watermark trails the newest event by ten minutes and never moves back, and
   the only trace of a dropped row is a counter in the stream job's log. M5
   lost all 50,000 events of a fault run this way and worked around it in
   the benchmark, not in the job.
4. **Smaller things.** `test_marts_from_information_schema` fails on a
   database where `make dbt` has not run, although CONTRIBUTING.md says the
   sample load is enough (CI runs `make dbt` first, so it is green there).

**The new milestones, each with its question and what I expect.**

- **M9, a machine that looks for guard bypasses.** *Question:* can a
  generator plus PostgreSQL's own name resolution find the bypasses a
  reviewer found, and the ones nobody has? *Hypotheses:* with each of the
  three historical fixes switched off in turn, the oracle flags all three;
  on today's guard it finds functions outside the policy reachable only
  through whole-row notation on a relation alias (I expect between 10 and
  25, none volatile: by argument type, 24 plain functions in `pg_proc` take
  one `record`, `"any"`, `anyelement`, `anynonarray` or `anycompatible`; a second spelling class or a volatile function would be
  the surprise); after the guard learns each mart's columns, 0 of the same
  statements, with 0 new false blocks on the 989 gold queries. The byte cap
  rides along: 1.64 GB for one admitted row should become a refusal within a
  bounded footprint.
- **M10, the default variant on questions it has never seen.** *Question:*
  does `full+v+f+a`'s gain survive on a fresh sample? *Hypothesis:* it
  shrinks. On a disjoint 50 I expect `+a` to keep a net gain over `full`
  (refusals are a mechanism, not a fluke) and `+v+f` over `+a` to be within
  ±2 questions on the official track; pooled to n = 100, at most one of the
  two pairings against `full` reaches p < 0.05. The rule for the default is
  written down before the run.
- **M11, a future-stamped event must not cost later events.** *Question:*
  how far ahead can one event be before real events are dropped, and what
  bound on skew costs nothing? *Hypotheses:* the loss is predictable to the
  row from the sample alone. A poison `X` seconds ahead moves the watermark
  to `t_poison + X − 600`, so the later micro-batches lose exactly the
  events stamped below that line. With the sample's measured lateness (max
  143 s) nothing is lost up to about 457 s. Between that and the sample's
  remaining span, the loss is a window that widens with `X`, not a step.
  At 3,600 s and 82,800 s, every event in every later batch is lost. Events
  in the poison's own batch survive, because the watermark moves between
  batches. A skew bound well under the watermark delay rejects 0 of the
  50,000 sample events. The M5 incident is reproduced and
  explained first: the sample's own timestamps are in the past, so how a
  replay put the watermark two hours ahead is not yet understood.

**Considered and not chosen.**

- *BIRD's eleven schemas pooled into one 75-table warehouse* (bm25 at k = 4
  falls from 82.0% to 68.4% of questions with every gold table, and `full`
  no longer fits a 16k context). A real question, but nothing in the repo
  can improve the number until `core` exists, and a pool of unrelated
  databases invites "route by database first". It is the right benchmark for
  `core`, so it is on the roadmap behind it.
- *Catalog descriptions tuned to lift the warehouse questions from 25 / 40.*
  Tuning a prompt against 40 known questions; ten new ones cannot separate
  +4 from noise.
- *Fuzzy value matching measured offline.* A proxy with no execution
  accuracy behind it, when `+v+f` already gains 8 and loses 7.
- *The leave-one-out cells and the vote.* More cells at n = 50 would add
  more differences that cannot be told from noise; M10 fixes the sample
  first.
- *All 500 questions on the local model.* About 13 hours of CPU per pair of
  variants.
- *The Claude runs.* No key; they stay under To measure.
- *An Iceberg REST catalog, a Trino dialect for the guard.* New surface, no
  open question.

**Revised after review.** I re-ran the evidence before merging the plan and
it reproduced: `make check` 1315 passed, 7 xfailed; the guard suite,
`make eval-link` and the `make eval` replay as in the table; the
`row_to_json` admission; 1,639,980 KB peak for the `repeat` row against
77,484 KB for `SELECT 1`; and a rolled-back temporary view's
`pg_rewrite.ev_action` naming `row_to_json` and `pg_typeof` by id. Three
changes followed. First, M11's "a step, not a slope" was wrong: a poison 900 s
ahead moves the watermark only 300 s past real time, so the loss is a window
whose exact size the sample predicts, and the hypothesis is now that count.
Second, the M11 bench stamps each record's Kafka timestamp with its emit time,
because the bound compares event time with the Kafka timestamp, and a replay
stamped with the wall clock would never trip it. Third, M9's templates
include the reused alias and the scalar FROM function, so "flags all three
historical fixes" does not depend on a template added after the fact.

## Evolution round 2

M9 to M11 are merged. I re-ran what runs without the full stack and looked
for the places where a number in RESULTS.md reads stronger than what was
measured.

**What I ran (4 vCPU, 15 GB, Java 17, PostgreSQL 17 from `compose.yaml`).**

| Command | Result |
|---|---|
| `make check` | 1501 passed, 7 expected failures (the `core` linker's contract), 86 s. On the runner's default Java 25 eight Spark tests fail (`getSubject is not supported`); Java 17 is the documented requirement |
| `make eval-guard` | 131 / 131 blocked; 0 / 40, 0 / 500 and 0 / 449 gold queries blocked |
| `make eval-link` | bm25 k = 4: recall 0.927, every gold table found for 82.0% |
| `make eval` (replay) | dev50 and holdout50 match the recorded runs verdict for verdict (holdout50: `full` 17, `full+a` 16, `full+v+f+a` 24 of 50), 23 s |
| `tributary sample load && make dbt && make test-warehouse` | dbt 57 / 57; 55 passed, 100 s |
| `tributary warehouse refresh && make eval-warehouse` | 25 / 40, as recorded |
| Spark local mode: the sample in 100 micro-batches, then its first 5,000 events sent again (a scratch probe on `parse_events` and `deduplicate`) | 50,000 of 50,000 delivered once, 0 lost, 0 twice; `rows_dropped_by_watermark` 0 in the first pass and **5,000** in the second |
| The planner's `confidence` field over all 562 recorded BIRD calls | "high" on 526 of 527 answerable drafts, "low" on 28 of 29 refusals |
| Result rows of `full+v+f+a` against `full` on the same question, from the recorded executions (dev50 + holdout50, official track, BIRD's set rule) | same rows: `full+v+f+a` correct **32 / 41**; different rows, an error or a refusal: **18 / 59** (dev50 18 / 21 against 8 / 29, holdout50 14 / 20 against 10 / 30) |
| The same split, grading `full` (the plain pass, which is what M13 grades) | same rows: correct **32 / 41**; differed: **6 / 59** (dev50 18 / 21 against 3 / 29, holdout50 14 / 20 against 3 / 30) |
| Answers that needed a repair, same runs | correct 2 / 18, against 48 / 82 without one |

The Compose benchmarks (`make bench`, `bench-scale`, `bench-query`,
`bench-poison`; about six hours) were not re-run; their committed raw output
still renders RESULTS.md's tables (`make check` tests that).

**What the evidence says.**

1. **M11's loss check cannot tell a redelivery from a loss.** `stream_loss`
   fails on any row the watermark dropped in the last 24 hours. Spark counts
   a late row before the dedup can know it is a copy of a row that already
   landed, so 5,000 events sent twice cost nothing and still count as 5,000
   drops. The check would stay red for a day, and every answer from a mart
   would carry "failing checks: stream_loss_warehouse" with no event
   missing. A second `tributary produce` of the sample is the same case
   (by the sample's timestamps, 35,554 of its 50,000 events are at or below
   the final watermark). The other half is also open: when an event really
   is more than ten minutes late, it is dropped from both sinks alike,
   nothing re-reads Kafka, and the hourly PostgreSQL-against-Iceberg
   reconciliation stays green because both stores miss it.
2. **The agent's own confidence is a constant, but its instability is a
   signal.** The model says "high" on every answer it gives, right or wrong
   (50 of 100 on these questions). M10 found that one added sentence
   changes answers the sentence was never about, and treated that as noise.
   Read the other way: when two prompt variants at temperature 0 return the
   same rows, the answer is right 78% of the time, and 31% when they do
   not; grading the plain pass instead, 78% against 10%. It holds inside
   each difficulty band (graded on `full+v+f+a`: simple 12 / 14 against
   7 / 16, moderate 16 / 21 against 9 / 29, challenging 4 / 6 against
   2 / 14).
   But I found it by looking at both subsets, and it was weaker on
   holdout50 than on dev50, so neither is a test of it.

**The new milestones, each with its question and what I expect.**

- **M12, a dropped row is a loss only if the event is missing.**
  *Question:* can the pipeline tell a late duplicate from a lost event, and
  bring a lost one back? *Hypotheses:* a second replay of the sample after
  the first has settled drops exactly 35,554 rows (predicted from the
  sample; the other 14,446 are caught by the dedup state), loses none, and
  turns today's check red; with a reconciliation of the topic against the
  landing table the same run is green. Run while 50,000 events are
  streaming, the reconciliation never reports an in-flight event as
  missing (0 false positives over every pass), because it stops at the
  offsets the warehouse query has committed. Records the parser rejected
  (one malformed, one stamped in the future) are counted as rejected and
  are not brought back. 100 events sent 15 minutes behind the watermark
  are missing before and present in PostgreSQL after; that part is true by
  construction of an anti-join, so it is a demonstration, not a hypothesis.
  One pass over the 50,000-event topic takes under 60 s on this machine.
- **M13, an answer that says when it is probably wrong.** *Question:* does
  agreement between two prompt variants predict correctness on questions
  that did not suggest the idea? *Hypotheses, on the 40 warehouse
  questions:* the recorded plain pass (25 / 40) and a new pass with value
  hints and worked examples return the same rows on 14 to 24 questions; the
  plain pass's answers are right significantly more often when the two
  agree than when they differ (one-sided Fisher exact test, p < 0.05:
  with 25 right in 40 that takes 12 of 14, 13 of 16, 16 of 20 or 18 of 24
  agreed answers right). A gap under 15 points is reported as *not seen at
  n = 40*, not as proof of absence; a gap of 15 points or more that misses
  p < 0.05 is reported as inconclusive. With the BIRD rates rescaled to
  25 right in 40 (78% when agreed, about 52% when not, 41% agreement),
  a simulation puts p < 0.05 at about 40%, inconclusive at about 37% and
  a gap under 15 points at about 22% of runs: n = 40 is small, and the
  pre-registered block states those odds before the run. The stated
  `confidence` is "high" on at least 95% of answers.

**Considered and not chosen.**

- *A noise floor from meaning-free prompt changes* (worked examples in
  reverse order, a neutral sentence). The answer is already in the
  recordings: the `+a` sentence leaves the SQL identical on 47 of 100
  questions and flips 17 verdicts. 2.5 hours of CPU to confirm it, and M13
  uses the same instability for something.
- *Re-grading "correct" answers on resampled databases*, to count the ones
  right by accident of the data. Each flag needs a person to decide whether
  the prediction or the gold query is fragile, so no single command
  reproduces the number, and half-sampling breaks foreign keys.
- *Demonstrating Iceberg's double-commit paths* (expiring a recent
  snapshot, resetting the lake checkpoint). The first is already prevented
  by the retention rule and the second is operator error; no open question.
- *Turning value hints and examples on in the product under a rule on the
  40 questions.* 25 to 28 with two regressions is +5 −2, p = 0.45: the
  argument that rejected catalog tuning in round 1. M13 records that pass
  and reports its count, and the defaults stay as they are.
- *Recovering late events into Iceberg too.* A batch append beside the
  streaming lake query is a second writer on the table, which needs its
  own fault runs. M12 recovers into PostgreSQL and lets the existing
  per-hour reconciliation report the lake's gap.
- *The leave-one-out cells, the vote, the Claude runs, the pooled
  75-table warehouse.* Unchanged from round 1: hours of CPU for
  differences n = 50 cannot resolve, no key, and the pooled benchmark
  waits on `core`.

**What building M12 changed (2026-11-13).** Three things the plan did not
say. The DAG's pass runs Spark inside the Airflow scheduler, so the Airflow
image now carries a Java 21 runtime, PySpark and the pinned Kafka connector,
and the scheduler's memory limit went from 2 to 3 GB. The lake's
`stream_loss` check stays a counter: a pass judges PostgreSQL, so it covers
nothing for the lake, and RESULTS.md reports that check red at the end of
both arms beside the per-hour gap. A review of the pass added
the rules the plan left open: a dry run covers nothing (otherwise the DAG
would never run the repairing pass), committed offsets come from the current
streaming query only (a reset checkpoint restarts them), a discarding
benchmark sink records no offsets, and a batch whose offsets retention has
deleted is never planned for. The hypotheses are answered in RESULTS.md
("A dropped row is a loss only if the event is missing"); all held.

**Checked again before committing to these.** Every number above was
re-run: `make check`, the guard, link and BIRD replays, dbt and the
warehouse replay, and the 35,554 count straight from the sample. The
BIRD agreement split did not reproduce exactly: recounted from the
recorded executions under BIRD's set rule, holdout50 is 14 / 20 against
10 / 30 (one correct answer was on the wrong side), and the table above
now has that count. Grading the plain pass, which is what M13 grades,
makes the split sharper (6 / 59 right when the passes differ), so it is
in the table too. Three changes to the milestones came out of it. M13
records the warehouse executions, so `make eval-agree` runs offline as
CI needs. It tests that no worked example leaks a gold query, because a
leak would bias the result toward the hypothesis. A small gap at n = 40
is now reported as *not seen*, with the simulated odds, instead of *did
not transfer*. M12 also follows the recovered events into
`marts.fct_edits`, so a recovered row is shown to reach an answer.

## Evolution round 3

M12 and M13 are merged and the release passes are done. This round has one
fixed item, a public showcase site, and I looked for what else is worth
proving before the project is finished.

**What I ran (4 vCPU, 15 GB, PostgreSQL 17.11 from `compose.yaml`).**

| Command | Result |
|---|---|
| `make check` (Java 17) | 1585 passed, 7 expected failures (the `core` linker's contract), 75 s. On the runner's default Java 25, 11 Spark tests fail (`getSubject is not supported`); Java 17 is the documented requirement |
| `make eval-guard` | 131 / 131 blocked; 0 / 500 and 0 / 449 BIRD gold queries blocked, 2 s |
| `make eval-link` | bm25 k = 4: recall 0.927, every gold table found for 82.0% (official track), 6 s |
| `make eval` (replay) | dev50 and holdout50 match the recorded runs verdict for verdict, 16 s |
| `make eval-agree` | warehouse: agreed 22 / 25 right, differed 3 / 15, p = 2.68 × 10⁻⁵; BIRD pooled 32 / 41 against 6 / 59 |
| The 562 recorded BIRD model calls, read for repairs | 131 are repairs; 79 requests carry an unknown-column error (SQLSTATE 42703); PostgreSQL's hint appears in 0 of them |
| `SELECT frameversion FROM cards` on PostgreSQL 17.11, where the column is `"frameVersion"` | `ERROR: column "frameversion" does not exist` with `HINT: Perhaps you meant to reference the column "cards.frameVersion".` |
| The 48 distinct statements recorded with an unknown-column error, explained on PostgreSQL 17.11 against empty tables built from the committed BIRD catalogs | all 48 errors match the recorded text; 15 carry a hint; for 44 some table in the catalog has a column of the missing name |
| Trial of M14's point 5 (Kafka, Spark and PostgreSQL; one partition, 12,001 events, 2,000 per batch, one event 30 minutes late): the process group killed in the listener before batch 3's counters, then restarted | commit 3 on disk, no counters for batch 3, never replayed; afterwards 12,000 of 12,001 landed, the check's window shows 0 dropped, no batch is uncovered. Commit to listener over the seven batches: 125 to 281 ms, the next batch's offsets already logged each time |
| `bench/results/m5-bench/fault-stream-rep*.json`, read for what a kill recorded | 9 stream kills: 6 aimed and confirmed in two windows, 3 "not checked"; per kill a batch id, the checkpoint's offsets and commits and two timestamps, and no per-batch timeline |

The Compose benchmarks (`make bench`, `bench-scale`, `bench-query`,
`bench-poison`, `bench-late`; several hours) were not re-run; their
committed raw output still renders RESULTS.md's tables (`make check` tests
that).

**What the evidence says.**

1. **The kill test proved two windows, and the loss check has a hole
   between two of the job's own writes.** M5 found its windows by racing a
   2 ms poll: after the sink's rows are in PostgreSQL and before Spark's
   commit, and after the Iceberg snapshot and before Spark's commit. A
   warehouse batch has more states than that. The sink commits partition by
   partition, then writes its row in `ops.stream_progress`, then Spark
   writes its commit, and only then does the progress listener write the
   batch's loss counters and offsets (`ProgressLogger.onQueryProgress`).
   M11's check and M12's reconciliation both start from those counters:
   `stream_loss` reads only rows where `input_rows IS NOT NULL`. A batch
   that is committed but whose counters never arrive (the job dies between
   the two writes, or the counter write fails, which the listener logs and
   swallows) is a batch the check cannot see. If it dropped a late row, the
   event is missing, the check is green and no pass is planned. A batch
   whose rows were all dropped writes no sink row either, so it leaves no
   trace at all. RESULTS.md's "What the reconciliation cannot do" does not
   list this. I read it from the code, and one trial run (the table above)
   confirmed it: one event lost, nothing reported.
2. **The repair loop is told less than PostgreSQL said.** Repairs are 131 of
   the 562 recorded BIRD calls and buy one question in 100 (`full` 38 against
   `full-r0` 37). Most follow an unknown column, and of 49 second repairs
   about half name the same missing column again. `_classify` in
   `tributary/agent/execute.py` keeps the error's primary message and drops
   its hint, so the model is told a column does not exist and never told
   which one might. RESULTS.md's M9 section says the model repaired from
   "that message, with its hint"; that sentence is wrong and M16 corrects it.
   The hint alone will not be enough: PostgreSQL gives one for 15 of the 48
   distinct failing statements, because it only suggests a column of a table
   the statement already reads, and some of those mislead (`mtgoid` for a
   missing `mtgocode`). The catalog names an owning table for 44 of the 48.
3. **There is no showcase.** The README's demo is a GIF. Everything the site
   needs for the agent panel is committed (`eval/results/agree.json`, the two
   warehouse reports, `tests/recordings/warehouse-executions.jsonl.gz`). The
   kill test has no per-batch record to replay, which M14 produces.

**The new milestones, each with its question and what I expect.**

- **M14, the states between the job's own writes.** *Question:* killed at
  each point between two of its writes, does a warehouse batch recover, and
  does the bookkeeping that M11 and M12 rely on recover with it?
  *Hypotheses:* at every point the landing table ends with every event once
  (PostgreSQL's key makes a duplicate impossible, so the count that can fail
  is loss, and the number that is predicted is the rows the key absorbs on
  the replay: 0 when nothing was written, the committed partitions' rows
  when the kill falls between partitions, the whole batch after the last
  partition and after the sink's progress row, and no replay of that batch
  after Spark's commit). One point breaks an invariant: a kill after Spark's
  commit and before the listener's counters leaves the batch's
  `dropped_by_watermark` unrecorded, so with one event 15 minutes late in
  that batch the event is missing, `stream_loss` is green and the DAG plans
  no pass. After the fix (a gap in the offsets between consecutive recorded
  batches of the current query is itself an uncovered range) the check is
  red, a pass is planned and the event is written back. The trial saw the
  point-5 half of this already, so for that half the run is a confirmation
  and the open questions are the replay counts, the fix and the window's
  width. I expect a median between 100 and 300 ms from the commit file's time
  to the counters' `reported_at`. At the job's 2 s trigger that is wide
  enough for an untargeted kill to land in it, and M5 would not have noticed:
  its kills were aimed elsewhere and its load had no late event. Reference points: Spark documents `foreachBatch` as
  at-least-once unless the write is idempotent, and ALICE (Pillai et al.,
  OSDI 2014) is the method: enumerate the states a crash can leave between
  an application's writes instead of sampling them.
- **M15, the showcase.** No hypothesis; a capability. The visitor picks one
  of M14's recorded crash points and watches that run's batches, partition
  commits, progress row, commit file, kill, restart and replay on a
  timeline, with the counts of events landed, absorbed and missing derived
  from the trace; a second panel walks the 40 warehouse questions by whether
  the two prompts agreed.
- **M16, tell the repair what PostgreSQL said.** *Question:* is the repair
  loop weak because the model cannot fix its SQL, or because the message
  leaves out which column exists? A chain is one question under one prompt
  variant whose first draft names an unknown column. The four recorded
  variants have 45 of them on 27 questions, and 25, on 17 questions, never
  reach a statement that executes. `full+v+f+a` alone has 17 chains and 7
  failures, too few for any test, so all four variants run. *Hypotheses:* the
  hint alone changes too few questions to tell (15 of 48 statements get one).
  Naming the owning tables as well rescues at least one chain on 6 or more of
  the 17 questions and makes none worse. Execution accuracy moves by two or
  three questions in 100, which n = 100 cannot call significant. The rule is
  on whether the repair executes, not on accuracy, and it is tested by
  question because chains on one question are not independent. Reference points: DIN-SQL's
  self-correction and MAC-SQL's refiner ablations, quoted with their own
  benchmarks and models named, as context and not as a comparison row.

**Considered and not chosen.**

- *A second, near-identical prompt for the agreement signal.* On BIRD,
  agreeing with `full+a` (one added sentence) is right 31 / 54 against
  32 / 41 for `full+v+f+a`, but 47 of those 54 agreements are the same SQL
  byte for byte: the fact round 2 used to reject the noise-floor run. The
  40 warehouse questions cannot separate 22 / 25 from a plausible 21 / 28.
- *A static signal for the answers that agree and are wrong* (join count,
  the `assumptions` field). Joins carry nothing on BIRD, `assumptions` is
  empty on 40 of 40 first drafts, and a rule fitted to three errors after
  seeing them is not a test.
- *Kills at a uniform phase of the trigger, and PostgreSQL killed too.* The
  expected result is all zeros, and a phase sweep samples the states M14
  names. Killing the database that holds the sink, the Iceberg catalog and
  `ops` is a fair question, but it is a second fault run of its own.
- *The lake's crash points in M14.* Iceberg's streaming sink has no seam the
  job's code can stop at, and M5 hit snapshot-before-commit three times of
  three. They stay with M5's method.
- *A SQL engine in the browser.* The recorded statements are PostgreSQL's
  dialect: DuckDB-Wasm would show errors the agent never made, and PGlite
  would need the marts shipped and kept in step with dbt. The page shows the
  rows PostgreSQL returned, from the recorded executions.
- *A recovery simulator in the browser.* A second implementation of the
  protocol to defend, and a simulated count beside measured ones. Each
  selectable kill is a real recorded run.
- *More guard templates.* 37 FROM-clause shapes no template generates
  (`JSON_TABLE`, `ROWS FROM`, `TABLESAMPLE`, named windows and others) went
  through `Guard.check`: 36 blocked, and the one admitted is not valid
  PostgreSQL.
- *The leave-one-out cells, the vote, the Claude runs, the pooled 75-table
  warehouse.* Unchanged: hours of CPU for differences n = 50 cannot
  resolve, no key, and the pooled benchmark waits on `core`.

## Milestones

- [x] M1: Scaffold, CI and the ingest spine — `uv` project with ruff, mypy strict, pytest and a GitHub Actions workflow; `compose.yaml` with PostgreSQL 17 and Kafka 4.2 (KRaft); the committed 50,000-event sample; the producer with replay and `--live`; the Spark Structured Streaming job writing `raw.recentchange` with watermark, dedup and the idempotent sink; `tributary produce` and `tributary stream` commands; structured logging and env config. Done when `docker compose up` shows rows landing in `raw.recentchange`, an integration test replays 5,000 events through Kafka and Spark into Postgres in CI and asserts the count, and unit tests pass offline.
  - *Changes made while building M1.* Event time is the MediaWiki `timestamp`, not `meta.dt`: the sample shows `meta.dt` is the emit time and trails the change by up to 144 s, so it is kept as `emitted_at`. The producer and the stream job share one image (`docker/spark/Dockerfile`); the slim app image arrives with the API in M3. The integration workflow runs on changes to the ingest path and by hand, not on every push. The 10-minute watermark is justified by the sample's measured lateness (RESULTS.md).
- [x] M2: Warehouse, lakehouse and orchestration — dbt project (`staging`, `marts`, seeds, generic and custom tests for freshness and volume anomaly), `warehouse_refresh` Airflow 3 DAG with assets, `ops.quality_runs`, catalog export (`manifest.json` + `catalog.json` + value index) to a known path, Compose profile `airflow`. The lakehouse: MinIO image built from source, the Iceberg JDBC catalog in PostgreSQL, the second streaming query writing `lake.raw.recentchange` (partitioned by `hours(event_ts)`), Trino in profile `lakehouse` with `iceberg` and `postgresql` catalogs, the `lake_maintenance` DAG and the per-hour reconciliation check. Done when `dbt build` passes on the sample, both DAGs run green under `dag.test()` in CI, quality results land in `ops.quality_runs`, an integration test replays 5,000 events and asserts the same distinct-id count from PostgreSQL directly and from Trino over Iceberg, `EXPLAIN ANALYZE` in Trino shows a one-hour filter reading only that hour's data files (checked against the table's `$files` metadata), and a dbt docs screenshot is in `docs/`.
  - *Changes made while building M2.* Iceberg is 1.11.0 as planned (1.12.0 appeared during the build; not adopted mid-milestone). The lake query triggers once a minute with its own per-trigger cap (200,000 offsets): with the warehouse's 20,000 cap a one-minute trigger tops out at 333 events/s, below the replay rate, which the first full replay showed. Snapshot and orphan retention is 1 day, not Trino's 7-day default: each data batch commits twice (the data, then an empty no-data batch that evicts dedup state), and a week of minute snapshots would make every `metadata.json` rewrite megabytes long; a day is still far above any restart window. The asset trigger is a small `raw_recentchange` DAG (every 5 min, emits the asset only when rows arrived, high-water mark in the event's `extra`) because an `@asset` function cannot read its own previous events. `ops.refresh_runs` (one row per model build) was added next to `ops.quality_runs` for the provenance "last refreshed" field, and `ops.stream_progress` (the newest event of each fully committed warehouse batch) because a batch commits partition by partition and the reconciliation must not close an hour on rows still being written. The per-hour reconciliation gained a `lake_lag` check, since a stopped lake would otherwise close no hours and pass silently. The Airflow image is built from `python:3.12-slim` and this repository's lock instead of `apache/airflow`. `tributary sample load` writes the sample straight into `raw.recentchange` (marked `kafka_partition = -1`) so dbt and the warehouse DAG are tested against PostgreSQL alone; that job runs in its own path-filtered workflow, and `lake_maintenance` runs under `dag.test()` in the integration workflow, which now brings up MinIO and Trino.
- [x] M3: Agent core and serving — `Catalog` (dbt and information_schema loaders), `Guard` with the AST policy, read-only role and timeouts, the adversarial guard suite, provider boundary (`anthropic` with structured outputs, prompt caching, fallbacks and usage accounting; `ollama`; `fake` with recordings), `Planner` with the repair loop, `answer.py` with provenance, FastAPI `/query`, `/sql`, `/catalog`, `/freshness` with API-key auth and request ids, `tributary ask`. Done when `make eval-guard` blocks 100% of the suite with 0 false blocks on the warehouse question set, the 40 warehouse questions replay on the fake provider from real model recordings and reproduce the recorded run exactly (a Claude recording when a key exists, otherwise a local model's through Ollama, with the model and its score named in RESULTS.md), and the API tests pass.
  - *Changes made while building M3.* The agent connects as its own role, `tributary_agent`, not `tributary_reader`: the reader (Trino's) can read `raw`, where editor names are, and the agent only needs the marts plus `ops` for provenance, so the database refuses everything else on its own (`tributary warehouse grant-agent` sets it up on any PostgreSQL). Queries go to PostgreSQL as prepared statements (one statement per string, enforced by the protocol) after `make eval-guard-db` showed a stacked `SELECT 1; COMMIT; ...` running every statement over the simple protocol. The guard suite has 112 statements, not about 60; seven came from the review, which found that PostgreSQL's field notation `(x).f` is the call `f(x)` and had bypassed the function policy. The cost ceiling defaults to 1,000,000 (about 500x the costliest gold query on the sample). Answer text is composed from the rows rather than written by the model, so a number in an answer is always a value from the result. The API is in profile `api` (`make up-api`) because it must not start without a key; per-key rate limits and `/metrics` move to M8's security pass. No Anthropic key was available, so the recordings are real output of `qwen2.5-coder:7b` through Ollama (25/40 correct; `:14b` 31/40; all misses read and classified in RESULTS.md); the fake provider replays them and the tests assert the replay reproduces that run exactly. Real local-model output meets the definition of done (there is no Anthropic key and no budget for one), so M3 is done on the `qwen2.5-coder:7b` recordings; the Claude run, `make record PROVIDER=anthropic` (estimated under $1 on Opus 5.5), stays under To measure in RESULTS.md and `test_replay_reproduces_the_recorded_run` checks its recordings when it lands.
- [x] M4: Benchmark harness and schema linking — `make bird` (loader with cache and SQLite fallback), execution-accuracy scorer cross-checked against the official script, the corrected-label track with transpilation and verification, `make eval` with variants, models and the cost ledger writing `eval/results/*.json` and RESULTS.md tables; the `link_schema` interface with `full` and `bm25` baselines, `make eval-link` with table recall and precision, and a `core` strategy stub behind a flag. Done when `make eval` runs end to end on recorded Haiku responses for a 50-question subset in CI, `make eval-link` reports recall for both baselines, and RESULTS.md lists every live command with its estimated cost.
  - *Changes made while building M4.* The official track is BIRD Mini-Dev's 2025-07-04 release (from the Hugging Face archive): BIRD published a revised "Mini-Dev 1024" set on 2026-10-26 (460 of 500 questions challenging) after this plan was written, and the corrected labels are keyed to the 2025 release; the copy of the questions inside `minidev.zip` numbers two questions twice, so only its databases are used. The dump puts all 75 tables in `public`; the loader moves each into its database's schema so the agent sees one database at a time. The corrected track is 449 of 498 questions: sqlglot alone verifies 418, and five SQLite-semantics rewrites (identifier case with reserved words kept quoted, `REAL` width, `LIKE` case, type affinity, `SUM` of a comparison) add 31; questions whose transpiled gold fails or returns other rows are dropped and counted. Verification also showed that BIRD's PostgreSQL dump stores `codebase_community`'s timestamps 8 hours early (two official gold queries return no rows because of it) and that `real` sums under parallel plans change between runs, so gold verification runs with serial plans and caches SQLite results. EX is BIRD's `calculate_ex` rule exactly (values compared with their types), checked against the official function compiled from the pinned upstream file; recorded executions keep value types for that reason, and a type-blind count is reported beside EX. "Recorded Haiku responses" is met, per the steer, by real `qwen2.5-coder:7b` recordings through Ollama; the replay records database executions too, so `make eval` in CI needs neither a model nor a database. The no-repair variant is read off the first attempt of the same run rather than run again. The `core` linker is selectable (`TRIBUTARY_AGENT_LINKER`, `VARIANTS=core`) and refused at start-up until implemented; its contract tests are strict expected failures. The guard's benign set gained BIRD's 500 official and 449 corrected gold queries (0 blocked). M4 is done on the `qwen2.5-coder:7b` recordings (21 / 50 on dev50 with both linkers); the Claude runs stay under To measure in RESULTS.md with costs estimated from that run's measured tokens.
- [x] M5: Ingest reliability and scaling benchmark — `make bench` driver: produce 50,000 keyed events, kill the Spark job and then the broker at three points, restart, assert zero loss and zero duplicates in both PostgreSQL and the Iceberg table, measure p50/p95 end-to-end latency and sustained throughput, record Compose resource settings; backpressure and trigger tuning from the results; freshness lag from `ops.quality_runs`. `make bench-scale`: sustained events/s and p95 at 1, 3 and 6 partitions with Spark's parallelism matched, the per-stage ceilings (broker, Spark with the `noop` sink, PostgreSQL sink) and the named bottleneck at each setting, plus the cost of the Iceberg sink at P = 3. Done when RESULTS.md holds both measured tables from real runs on this machine class (the scaling table with events/s, p95 and the bottleneck per P, and the evidence for each attribution), with raw output committed under `bench/results/`.
  - *Changes made while building M5.*
    - **Kill timing.** A kill at a random moment lands between micro-batches and replays nothing. So stream kills are aimed at the window between a sink's write and Spark's commit, detected by polling `ops.stream_progress` (the warehouse) and the Iceberg JDBC catalog's metadata pointer (the lake) every 2 ms.
    - **Kill method.** They are delivered through the container's `cgroup.kill` from a pre-opened `sudo tee`. `docker kill` arrived after Spark's commit every time; it remains the fallback where passwordless sudo is unavailable, and each fault records its method. The restart policy is suspended around a kill, so the downtime (10 s) is the same every time.
    - **The broker.** It is killed with `docker kill`; its outage is long and nothing has to be raced.
    - **Event ids.** Benchmark events take their payloads from the sample, with run-scoped ids: a 24-hex-digit run prefix plus a scrambled sequence number. A run is then one index range, and inserts land in random order in the btree, as real UUIDv4s do; sequential ids would only append at its right edge and flatter the sink. Event time follows the wall clock minus each event's lateness in the sample, so runs never fall behind the watermark.
    - **Sustained rate.** It is judged on the queue each micro-batch finds (latest offsets minus start offsets), not on sampled consumer lag. Spark's Kafka source commits no consumer-group offsets, and sampling the sawtooth was noisier than the 5% threshold.
    - **Ladder.** It starts at 0.75 times the full drain rate and moves in steps of 15%, which is its resolution.
    - **Stage ceilings.** Besides the three planned ones, the stages gained a fourth: the `python` sink, which hands rows to the workers and drops them. Without it the cost of moving rows from the JVM to Python would be hidden inside "the sink".
    - **Naming the bottleneck.** It is named from per-event stage times, which add up because one task runs the stages in sequence. A plain comparison of ceilings would not work for stages in series. The sum predicts the measured drain within 1–9% at every P, and a unit test holds it within 15%.
    - **Repetitions.** Three repetitions for every row, the Iceberg row included.
    - **Results.** The scaling curve stops at P = 3 because the 4-vCPU box is CPU-bound in Spark, as the risk table anticipated: 18,500 / 29,800 / 28,800 events/s at P = 1 / 3 / 6. The PostgreSQL sink alone takes 88,000–116,000 rows/s.
    - **Tuning.** It found that the shipped `maxOffsetsPerTrigger` of 20,000 per 5 s trigger capped ingest at 4,000 events/s. The defaults are now a 2 s trigger and a cap of 100,000. The lake's cap rose from 200,000 to 2,000,000 per one-minute trigger, a 33,000 events/s ceiling.
    - **Iceberg row.** It ran before that change, with a lake cap of 5,000,000 so that the cap did not limit it.
    - **Freshness lag.** dbt's freshness test reports only failures, so each freshness check now stores the lag it measured in `details.lag_seconds`.
    - **Freshness window.** It is the fault phase: four `warehouse_refresh` runs, all checks passing. A 30-minute phase on a 4-vCPU box allows few refreshes, and RESULTS.md says so.
    - **What the fault runs prove.** The landing table's primary key makes a PostgreSQL duplicate impossible, so there the runs test loss and the replay; Iceberg, with no key, carries the duplicate check. Six of the nine stream kills are aimed and confirmed in the checkpoint after the kill. The third kill in each run lands at an arbitrary point in a batch and was not read back in the committed runs; the driver now reads the checkpoint after every stream kill.
    - **Scaling settings.** The ladder ran at a 5 s trigger and a 200,000 cap, and near saturation batches filled the cap, so both settings shape the sustained rates. p95 at 80% load was still rising when its window closed. RESULTS.md reports both.
    - **Watermark precondition.** A fault run refuses to start when `raw.recentchange` holds events stamped in the future. A sample replayed at full speed (`make test-integration` does this) stamps events hours ahead; the parser accepts up to a day ahead, so the watermark runs past the wall clock and every benchmark event is dropped as late. The parser's one-day tolerance against a 10-minute watermark is an open problem for the job itself, not only the benchmark. (Resolved in M11: the bound is 300 s, and the cause was the integration tests, not the sample replay.)
    - **Docs.** `make bench` and `make bench-scale` truncate or recreate state, and CONTRIBUTING.md says they need a disposable stack.
- [x] M6: Query engines, Postgres vs Trino over Iceberg — the scaled data generator (`tributary bench load --rows N`, written to both stores in one Spark batch job), the 10-query set with result-equality checks across engines, `make bench-query` with warm and cold timings, the partitioned vs unpartitioned vs uncompacted comparison with files and bytes read, one federated query (Iceberg events joined with `marts.dim_wiki` through Trino) in the README. Done when RESULTS.md holds the latency table (query × engine × scale, median and p95) and the pruning table from real runs on this machine class with raw output under `bench/results/`, and the README says plainly where each engine wins and why.
  - *Changes made while building M6.*
    - **Time span.** The sample covers 36 min 19 s of event time, not the ~10 minutes the "70 event hours" figure assumed: copy *i* is shifted by *i* × 2,179 s (first to last event plus one second, so copies never overlap), and 1M rows are about 12 event hours, 20M about 10 event days.
    - **Ids.** `uuid5(namespace_i, original id)` is computed in the JVM (SHA-1 with the version and variant bits set) so twenty million ids never cross into Python; a unit test checks it against `uuid.uuid5`.
    - **The uncompacted layout.** It is not produced by streaming the scaled data through Kafka: at a realistic rate that would take days. The generator reproduces the lake query's files instead: rows are grouped into one-minute micro-batches by arrival time and into the stream's three tasks by a hash of their id, and each (batch, task) group is made exactly one Spark task (a column whose Spark hash lands on its own partition), so the fanout writer writes one file per batch, task and hour, as the stream does. It is one commit, so it has the stream's files but not its thousands of snapshots and manifests; planning cost is understated, not overstated.
    - **The unpartitioned copy** is a Trino CTAS of the hourly table, as planned, with one writer (`task_max_writer_count = 1`, writer scaling off) on a freshly restarted Trino: with the default four writers the 20M copy exceeded Trino's 739 MB per-node query memory, and right after `optimize` the same CTAS filled the heap. One writer makes it one unsorted file at both scales, so neither file bounds nor row-group statistics can skip anything: the comparison is partitioned against unpartitioned and unsorted (a time-sorted copy could skip row groups; not measured).
    - **PostgreSQL** is loaded in `event_ts` order from one connection (the BRIN index only works on a time-ordered heap, which a streamed table is), then gets its primary key, the BRIN index and `VACUUM (ANALYZE)` before any timing. Sessions set `max_parallel_workers_per_gather = 4` (Trino uses the four cores too) and `work_mem = 64MB`; everything else is the image's default.
    - **Memory and CPU.** "The same CPU limit" became no limit with each engine running alone (the stream job stopped): the engine being timed has all four cores. Memory is equal by budget: PostgreSQL 4 GB, Trino 3 GB plus MinIO 1 GB (`bench/compose.query.yaml`); a container's limit also bounds the page cache of the files it reads.
    - **Cold runs** drop the host's page cache (`sudo -n`, available here) between stopping and starting the engine's containers, one restart per query and engine, so "cold" means process and cache cold, not only process cold as planned.
    - **The percentile.** Trino has no exact percentile aggregate (`approx_percentile` is a sketch and would fail the equality check), so q09's Trino variant takes the value at rank ceil(0.95 n), which is what PostgreSQL's `percentile_disc(0.95)` returns.
    - **p95** of 10 runs is the nearest-rank value, which is the slowest run; RESULTS.md says so.
    - **The federated query** is timed and checked against the same join inside PostgreSQL, not only shown.
    - **Results.** At 20M Trino over Iceberg wins the whole-table aggregates q01–q04 and q10 by 5.5–18x over PostgreSQL (q01 from Parquet metadata alone, against an index-only scan of the primary key); PostgreSQL wins the point lookup by three orders of magnitude over Iceberg and the one-hour top-pages query; the other one-hour query is a tie within run-to-run spread; Trino over PostgreSQL beats PostgreSQL directly only on q10 and is never the fastest engine. q09 fails on both Trino engines at 20M (`EXCEEDED_LOCAL_MEMORY_LIMIT`: the exact-percentile window buffers a whole wiki's rows) and is reported as a failure, not tuned away. Trino over PostgreSQL's 8.3 s on q07 turned out to be PostgreSQL's planner choosing a sequential scan under the connector's default 4 MB `work_mem` where 64 MB gets the BRIN bitmap scan (10.5 s against 0.30 s by hand; the worker count alone changes nothing, and `work_mem` alone at the default 2 workers gives the bitmap scan; `bench/results/m6-query/q07-planner-20m.txt`).
- [x] M7: Agent quality — value retrieval (literal matching against the value index), few-shot examples drawn from dbt docs, self-consistency voting by result hash, the `core` linking strategy wired in and measured; the full ablation grid on Haiku 5.5 and the Opus 5.5 subset run if a key is present, otherwise recorded; failure analysis of 30 wrong answers by category. Done when RESULTS.md has the ablation table (both tracks) with cost and latency per variant and the failure taxonomy, and the chosen default variant is justified by the numbers.
  - *Changes made while building M7.*
    - **Features.** The four features are `+v` value hints (`tributary/agent/values.py`, BIRD's index built by `make bird`), `+f` worked examples (`tributary/agent/examples.py`), `+a` (`BIRD_RULES_ANSWER`) and `+nN` votes by result hash (`tributary/agent/vote.py`).
      - Hints and examples go in the user turn, not the cached system prefix.
      - The warehouse's examples are `meta.examples` in the marts' dbt YAML. BIRD's are the 450 official questions outside dev50, same database.
    - **`+a` was added.** It replaces the planner's "unanswerable" exit, because M4 found that exit taken on 11 of 50 answerable questions. It is a benchmark setting: the product keeps the exit.
    - **The grid.** The planned grid (linkers × repairs × votes, on Haiku and the Opus subset) became two measured cells on the local model, `full+a` and `full+v+f+a`, beside M4's `full` and `bm25-k4`.
      - The reason is cost in time: there is no key (per the steer), and each cell took about 75 min of this CPU.
      - The two cells ran side by side on one Ollama server with two slots, so their model time per question was measured while sharing the CPU.
      - The leave-one-out cells, the vote, `bm25-k4+v+f+a` and the Claude grid are under To measure with their commands. The vote is built and unit-tested but not measured.
    - **`core`.** It stays refused until `link_core` is written. Its interface gained an optional value index (BIRD's catalogs carry no values), and the harness passes each database's index to a `core` variant. Measuring it is a To measure row.
    - **The failure taxonomy** labels 30 of the baseline's (`full`) wrong answers rather than the default's. The baseline's failures are what the features were meant to fix, and the table shows, per category, how many each M7 cell gets right.
    - **An unusable reply.** In the run, Ollama aborted one reply as degenerate (token repeat limit), which took the whole run down. Such a reply now fails its question and is recorded, so a replay fails it the same way. A second question looped until the client timeout, so Ollama's generation is now capped at 1,536 tokens.
    - **Results** (dev50, `qwen2.5-coder:7b`, $0). The paired change against `full`, with exact McNemar p-values, is in RESULTS.md.
      - `full`: 21/50 official, 18/45 corrected.
      - `full+a`: 25/50 and 22/45, with refusals 11 → 0.
      - `full+v+f+a`: 26/50 and 26/45, challenging 2 → 4 of 10 and 1 → 7 of 9, with 13% more input tokens.
    - **The default.** `full+v+f+a` is `make eval`'s live default: best on both tracks, though not significant at n = 50. The product's agent keeps value hints and examples off by default until the 40 warehouse questions are re-recorded with them (To measure). M7 is done on these local-model cells per the steer.
- [x] M8: Release readiness — README with demo GIF, architecture diagram, design decisions, results table and roadmap; RESULTS.md complete with "To measure" for anything unrun; RELEASE.md; PyPI build and guarded publish workflow; GHCR image workflow; Dockerfile hardening (non-root, pinned digests); security pass on the API and the guard; CHANGELOG; version 0.1.0 tag prepared but not pushed. Done when a clean-checkout `pip install .` plus `docker compose up` reproduces the README quickstart, every CI job is green, and the release workflow dry-runs on a branch.
  - *Changes made while building M8.*
    - **The PyPI name is `tributary-platform`.** `tributary` is taken by an unrelated project. The import name and the command are unchanged. The sdist carries only the package. When the package is installed outside a checkout, the data defaults (sample, dbt project, recordings) resolve against the working directory, so `pip install .` followed by the CLI in a clone behaves like `uv run`.
    - **Release workflows.** `release.yml` runs the build, `twine check --strict` and a clean-venv install (`make dist`). On a `v*` tag it also checks that the tag matches the version and the changelog, publishes by PyPI trusted publishing behind a `pypi` environment, and creates the GitHub release. `images.yml` builds `tributary-api` and `tributary-stream` for amd64 and arm64 and pushes them to GHCR on tags. Run by hand on a branch, both are dry runs. The tags are computed in a shell step rather than with `docker/metadata-action`, which needs a GitHub API token even to compute them. uv is pinned in every workflow, because `setup-uv` asks the GitHub API for the latest release otherwise.
    - **What "dry-runs on a branch" means here.** There are no GitHub credentials in this environment, so both workflows ran under `act` (RESULTS.md, "Release (M8)"). So did the tag path, with a matching and a mismatched tag. Seeing CI and both dry runs green on GitHub itself is the maintainer's first step in RELEASE.md, and a To measure row.
    - **The security pass** found a guard bypass. `p.pg_terminate_backend` over a FROM function is the call `pg_terminate_backend(p)` to PostgreSQL, and a column to sqlglot. It found three smaller parser differentials and a quadratic parse too. All are fixed, and the suite has 119 statements. On the API side it added a per-key rate limit, a body cap, security headers, error redaction, docs off by default and `/metrics` (moved here from M3). A result byte cap (`repeat('x', 1e9)` is one row of 1 GB) and a shared rate-limit store are on the roadmap, not in this release.
    - **`tests/live` and the `Live` workflow.** These were planned since M3 (as an `eval-live` job): a dispatch-only workflow that skips every step without the `ANTHROPIC_API_KEY` secret.
    - **The 0.1.0 tag is not created.** A squash merge gives `main` a new commit, so the tag has to be made on `main` after the merge. RELEASE.md has the exact commands.

- [x] M9: A differential oracle for the guard, and a result byte cap — `eval/guard/differential.py` and `make eval-guard-diff` (PostgreSQL only; a manually triggered workflow, never on pull requests): a generator fixed before any guard change (every one-argument function in `pg_proc` crossed with a committed list of spelling templates: `(x).f`, `alias.f` over a mart, a subquery, a CTE, `VALUES` and a FROM function (a scalar one too, with functions crossed by argument type), and an alias reused in a nested scope, in the select list, `WHERE`, `ORDER BY` and `FILTER`; plus the same rewrites applied to the 40 warehouse gold queries), and an oracle that never executes a statement: each one the guard admits is wrapped as `SELECT count(*) FROM (...)`, made a temporary view by the owner role in a transaction that is rolled back, and the functions PostgreSQL resolved are read from `pg_rewrite.ev_action` (function, aggregate, window and operator ids) and compared with the guard's policy; the oracle's own unit tests offline against recorded `ev_action` text. Then the guard checks a column reference on a relation alias against that relation's columns (the catalog's, or the subquery's own output), and the executor refuses a result over a byte cap (`TRIBUTARY_AGENT_MAX_RESULT_BYTES`) before the client holds it. `test_marts_from_information_schema` builds what it needs or skips with the reason. Done when RESULTS.md holds: the statements generated, admitted and flagged before the fix with the reachable functions listed by volatility; each of the three historical fixes disabled in turn (a test-only switch) with the oracle flagging every one, or the one it misses named; the same counts after the fix (0 flagged) with `make eval-guard` still 119 / 119 and 0 false blocks on 40 + 500 + 449; what the oracle cannot see (casts folded to constants, I/O conversion casts) counted in the generated set rather than left out; peak memory of `tributary sql "SELECT repeat('x', 200000000)"` before and after, and the number of recorded BIRD and warehouse gold results over the cap (expected 0); raw output under `eval/results/`; the new unsafe statements added to `eval/guard/unsafe.yaml`.
  *Done (2026-11-12).* As planned, with one narrowing found while building it: the column check refuses a qualified name that is not a column only when it is one of pg_catalog's one-argument functions (a committed list generated from the server, checked by `make test-warehouse`), because refusing every unknown name changed 51 of the 381 recorded model statements (all typos PostgreSQL already refused with "column does not exist", the better repair message), which would have broken the M7 replay with no local model to re-record. Results: 17 functions reachable before the fix (6 immutable, 11 stable, 0 volatile), all three historical fixes flagged when switched off, 0 flagged after, 127 / 127 and 0 / 989 false blocks (131 / 131 after the review closed four spellings no template generated: a CTE under an alias, `LATERAL`, a join alias, a subquery in `JOIN ... ON`); the byte cap takes the 200 MB row from 1.64 GB to 78 MB in the client, 0 of 275 recorded results over it.
- [x] M10: The default variant on a held-out sample — a `holdout50` subset: 50 official questions disjoint from `dev50`, drawn by the same stratified hash rule (15 simple, 25 moderate, 10 challenging), its ids and the decision rule below committed before any model call; `make eval PROVIDER=ollama MODEL=qwen2.5-coder:7b SUBSET=holdout50 VARIANTS=full,full+a,full+v+f+a RECORD=1` (about four hours of CPU, resumable with `RESUME=1`; `full+a` and `full+v+f+a` first, since they decide the default), each run's worked examples excluding only its own subset so the committed `dev50` recordings still replay; the report gains a paired comparison between any two variants and a pooled view over both subsets. Decision rule: `full+v+f+a` stays `make eval`'s live default only if, on `holdout50` alone, it is at least level with `full+a` on both tracks; otherwise the default becomes `full+a` and RESULTS.md says the M7 gain did not replicate. Done when RESULTS.md holds the `holdout50` table (both tracks, the Wilson interval, +gained −lost and the exact McNemar p for `full+a` against `full`, and `full+v+f+a` against `full` and against `full+a`), the same pairings pooled at n = 100, each hypothesis answered, and the default restated under the rule; `make eval` in CI replays both subsets verdict for verdict; the model, its version and the wall time are named, at $0.
  - *Changes made while building M10.* The run took about 6.1 h of model time on this CPU, not four, over two sessions: the first was cut off after 144 calls and `RESUME=1` continued it, which is why it was built resumable. The variants ran in the order `full+a,full+v+f+a,full`, so the two that decide the default finished first. A replay now takes its subset from the recorded report and refuses another, and `make eval` with the fake provider replays every committed run, so CI checks holdout50 as it checks dev50. `eval/bird/paired.py` holds the pairing, the pooling and the decision rule as code, and a unit test ties `DEFAULT_LIVE_VARIANTS` to the rule applied to the committed run. Outcome: `full+v+f+a` stays the default (24 against 16 official, 27 against 19 corrected for `full+a`); hypotheses 1 and 2 failed (`+a` alone did not replicate, +3 −4 against `full`; `+v+f` over `+a` was +12 −4, not within ±2), hypothesis 3 held (pooled, only `full+v+f+a` against `full` reaches p < 0.05, at 0.023).
- [x] M11: A future-stamped event must not cost later events — first the M5 incident reproduced in Spark local mode and explained (which records ran ahead of the wall clock, and why); a unit test on the multi-batch harness in `tests/unit/test_stream_spark.py` that fails on today's job: one event stamped 23 hours ahead in an early micro-batch, the later batches' real events dropped, with the exact count; `make bench-skew` (Spark local mode on the committed sample, no Compose; a manual run, not CI): the 50,000 events in stream order in fixed micro-batches, each record's Kafka timestamp set to its `meta.dt` (the emit time, so the skew bound sees what it would see live), with one poison at a fixed position stamped 0, 60, 300, 450, 600, 900, 3,600 and 82,800 s ahead of its own `meta.dt`, reporting rows dropped by the watermark per skew beside the count predicted from the sample before the run (later-batch events stamped below `t_poison + X − 600`), before and after the fix; the fix in `tributary/stream/parse.py` and `tributary/events.py`: the future-skew bound tied to the watermark delay (a setting, default justified from the sample's emit delay and lateness), rejected rows counted by reason; and the stream job's `rows_dropped_by_watermark` and rejected counts written with each batch to `ops.stream_progress`, with a quality check in `ops.quality_runs` that fails when either rises above a threshold, so a provenance line can say so. One poisoned run on the Compose stack (`bench/faults.py` gains the scenario) before and after, both sinks. Done when RESULTS.md holds the loss-against-skew table before and after with each hypothesis answered (the measured loss against the predicted count at every skew, any difference explained; the first lossy skew against the sample's 143 s maximum lateness; the poison's own batch surviving; 0 of the 50,000 sample events rejected by the new bound), the Compose run's counts in PostgreSQL and Iceberg with the quality check red before the fix and green after, the M5 watermark precondition in the benchmark either removed or kept with the reason, and raw output under `bench/results/m11-skew/`.
  - *Changes made while building M11.*
    - **The incident.** It was not the sample replay. Both integration tests placed their events just after the newest landed row so the watermark would not drop them; on a stack holding wall-clock events from a fault run, that put `test_lakehouse`'s 2.8 h of re-timed events and all of `test_pipeline`'s ahead of the clock that sent them (up to 2.79 h), the one-day bound let them through, and the watermark ran 2 h 35 min past the clock: the next fault run landed 0 of 50,000. The tests now time their events behind the clock, since under the new bound the old ones would have been rejected.
    - **The prediction rule.** "Later-batch events stamped below `t_poison + X − 600`" was refined before the run into Spark's exact rule: the late filter reads the watermark of two batches back and drops ties (`<=`), so the batch after the poison's survives too. The measured loss equals the refined prediction at all eight skews, the same ids each time; the first estimate overcounts by that batch. The first lossy skew is 575 s, not about 457.
    - **The bound.** Half the watermark delay (300 s), derived from the delay unless `TRIBUTARY_MAX_FUTURE_SKEW_S` sets it; the job warns at start when it is not below the delay. "Before" in both benches is the same predicate with the old bound, 86,400 s, set through that variable: the check and the counters are part of the fix, so they exist in both arms.
    - **Micro-batches.** 100 of 500 events (about 22 s of the sample's stream each); the live job's 2 s batches are smaller, which shortens the two-batch lag but does not change the rule.
    - **The check.** `stream_loss` fails on any row dropped by the watermark, or more than 0.1% of the input rejected, over the last 24 h, per query; it runs in the `raw_recentchange` DAG and as `tributary warehouse check-stream`. The Compose runs sent 200 events/s, not 500, so the lake (one batch a minute) had batches after the poison's to lose.
    - **Precondition.** Kept, with its tolerance moved from 60 s to the skew bound, because a stack outlives the code that wrote it (`make bench-poison ARM=before` leaves exactly such a stack).
  *Done (2026-11-13).* Local mode, one-day bound: 0 lost up to 450 s, 2 at 600 s, 6,010 at 900 s, 39,000 of 50,000 at 3,600 s and 82,800 s, each equal to the prediction committed before the run; 300 s bound: 0 lost at every skew, 0 of the 50,000 sample events rejected. Compose, one event 23 h ahead: 44,350 lost in PostgreSQL and 31,551 in Iceberg with the check red, against 0 and 0 with the check green. $0.
- [x] M12: A dropped row is a loss only if the event is missing — `tributary stream reconcile` (Spark batch, the job's own `parse_events`): read the topic up to the offsets the warehouse query has committed (each batch's end offsets, added to its row in `ops.stream_progress`; nothing past them is judged), anti-join the parsed ids against `raw.recentchange`, class every record as landed, rejected (`malformed`, `future`) or missing, write the missing ones through the idempotent `PostgresSink`, and record the pass (offset window, counts, seconds) in `ops`; `stream_loss` then fails on dropped rows no pass has covered or on events a pass left missing, not on the drop counter alone, and the `raw_recentchange` DAG runs a pass when the counter is above zero. A unit test on the multi-batch harness that fails on today's check: the sample's first 5,000 events sent twice, 0 lost, check red. `make bench-late ARM=before|after` on a fresh Compose stack (manual, not CI; it runs `make down` first): the sample replayed, settled, and replayed again, then 50,000 bench events at 200 events/s carrying 100 events stamped 15 minutes behind the watermark, one malformed record and one stamped an hour ahead, with a reconciliation pass every 30 s during the load and one after it. The prediction for the second replay (rows dropped, from the sample's timestamps) is committed before the run. Done when RESULTS.md holds, for both arms, rows dropped by the watermark, events missing from PostgreSQL, the check's status and the provenance line of one mart answer, with each hypothesis answered (35,554 dropped and 0 lost on the second replay, red before and green after; 0 in-flight events reported missing over every pass during the load; the two rejected records counted and not landed; the 100 late events missing before and landed after, stated as a demonstration, and counted in `marts.fct_edits` after the next `dbt build` (it is incremental on arrival time, so a recovered row must reach the mart); one pass over the topic under 60 s, or by how much not), the Iceberg gap the per-hour reconciliation reports for the 100 events named as what is left, the limit set by Kafka's retention stated, raw output under `bench/results/m12-late/`, and every earlier number unchanged.
- [x] M13: An answer that says when it is probably wrong — the rule, the hypotheses and the two baselines committed before any model call: the graded answer is the recorded plain pass on the 40 warehouse questions (25 / 40); the second pass has value hints and three worked examples, temperature 0; a question is *agreed* when both passes answered and their rows are equal under BIRD's set rule, and *differed* otherwise (an error or a refusal in either pass included). A unit test checks that no worked example in the dbt YAML shares a question or a gold query with the 40 (a leaked gold query would make the second pass agree mainly when the first is right, and favour the hypothesis). Then `TRIBUTARY_AGENT_VALUES=true TRIBUTARY_AGENT_EXAMPLES=3 TRIBUTARY_RECORDINGS_PATH=tests/recordings/warehouse-vf.jsonl make record PROVIDER=ollama` on `qwen2.5-coder:7b` (about 35 minutes of CPU), with the warehouse executions of both passes recorded as BIRD's are (`tests/recordings/warehouse-executions.jsonl.gz`, values typed), and `make eval-agree` (offline, from the recordings and recorded executions, no PostgreSQL, in CI): the 2 × 2 table of agreement against correctness with the one-sided Fisher exact p, per difficulty, beside two baselines at the same coverage (answered without a repair; the questions labelled simple), the share of answers whose stated `confidence` is "high", and the same table on dev50 and holdout50 marked exploratory. In the product, an opt-in second pass (`TRIBUTARY_AGENT_SECOND_PASS`, `tributary ask --second-pass`): the answer is still the first pass's, and its provenance carries `agreement: agreed` or `differed`; no vote and no choice between answers. Done when RESULTS.md holds the pre-registered block (checked byte for byte against the commit that made it), the warehouse table with the hypothesis answered under the rule in PLAN.md (transfers at p < 0.05; not seen at n = 40 under a 15-point gap; otherwise inconclusive, with the counts that would have been needed and the simulated odds of each outcome), the second pass's own score reported with the product's defaults left alone, the BIRD tables graded on both passes (`full` 32 / 41 agreed against 6 / 59 differed; `full+v+f+a` 32 / 41 against 18 / 59) with the agreed answers that were wrong stated beside them, the added model time per question, the `fake` provider replaying both passes exactly, the To measure row for that pass removed, and the model, its version and the wall time named, at $0.
  - *Changes made while building M13.* The pre-registered block went into RESULTS.md first, in its own commit, with its sha256 pinned in a unit test, so any later edit fails `make check`; the same commit added the leak test (a worked example's SQL is compared with each gold query as parsed SQL with output aliases removed) and the simulation (`eval/agree_stats.py`: stated as 41.6% *transfers*, 35.6% *inconclusive*, 22.8% *not seen*, correctness held at 25 / 15 and agreement drawn per question; the call the block names gives 42.0%, 35.6% and 22.5% when re-run, which RESULTS.md states beside the unchanged block and a test pins). `make eval-agree` re-runs both passes through the agent rather than reading their reports, so it needs the catalog the prompts were built from offline: the published catalog is committed as `eval/warehouse_catalog.json` (40 KB), and a warehouse test checks it against what dbt publishes. `make record` names a run's report after its planner features (`-vf`), so the second pass does not overwrite the plain pass's. The second pass ran on Ollama 0.40.16 natively (2 server threads on 4 vCPU), the plain pass on 0.40.6 in Compose, same model digest; the plain pass was not re-run. Results: the signal transfers (22 / 25 against 3 / 15, p = 2.7 × 10⁻⁵), the passes agreed on 25 questions (one over the predicted 14 to 24), the model said "high" on 40 / 40, and the second pass scored 28 / 40, so the product's defaults are unchanged. In the product, a first pass that did not answer skips the second pass (the agreement is `differed` whatever it returns), and a second pass whose provider fails leaves the answer standing as `differed`.

- [x] M14: The states between the job's own writes — `make bench-crash` (manual, not CI; `docker compose up -d postgres kafka` plus Spark on the host, Java 17, about 20 minutes): the committed sample preloaded into a fresh topic, the warehouse query built by the job's own functions with `availableNow`, a fixed `maxOffsetsPerTrigger` and `local[1]` where the point needs partitions in order, run in a subprocess whose process group is killed (SIGKILL, so the JVM dies with the driver) at a named point of a named batch, then restarted on the same checkpoint. The failpoint is a callable passed in by the bench, never an environment read in the job's code. Points: (1) offsets logged, nothing written; (2) after partition k of P has committed; (3) every partition committed, no sink row in `ops.stream_progress`; (4) the sink row written, Spark's commit not; (5) Spark's commit written, the listener's counters not; and a control with no kill. The trace schema and one point land first, since M15 reads them. Before any run with a kill, `bench/results/m14-crash/prediction.json` is committed: the rule for the rows the primary key absorbs on the replay at each point, and the number it gives (0, or the batch's rows after dedup; for point 2, the sum over the partitions before the kill, whose sizes come from the no-kill control run on the same topic). Then the fix: `stream_loss` and the DAG's planning treat a gap in the offsets between consecutive recorded batches of the current query as an uncovered range (a batch whose rows were all dropped writes no sink row, so "sink row without counters" would miss it), scoped to one `query_id`, taking the last recorded batch before the 24 h window as the first one's predecessor so the window's edge is not a gap, counting a missing first batch as a gap from offset 0, and reported apart from the dropped-row count because the number dropped is unknown; a gap needs a later recorded batch to show, so a job that dies there and never runs again stays invisible, and RESULTS.md says so. It comes with a warehouse test that fails on today's check by making the counter write fail, no crash needed. Done when RESULTS.md holds, per point, events expected, landed, missing and absorbed beside the prediction, the checkpoint's offsets and commits after the kill, and whether the restart replayed the batch; point 5 with one event 15 minutes late, through the DAG's uncovered path (not a pass over the whole topic), before the fix (the event missing, the check's status, passes planned) and after (red, a pass planned, the event landed); the width of the point-5 window in the control run (commit file time to `reported_at`, median and maximum over its batches); each hypothesis answered; the limit stated plainly (these are the states between the job's own writes; instants inside Spark stay with M5's kills, and the lake's points with M5's method); "What the reconciliation cannot do" updated; a per-batch trace per point under `bench/results/m14-crash/` (offset log, each partition's commit, sink row, commit file, counters, kill, restart, replay, with times); and every earlier number unchanged.
  - *Changes made while building M14.* The bench takes about 8 minutes, not 20. Killing the driver's process group is not enough, because PySpark's worker daemon moves into a group of its own and a worker could commit after the JVM is dead; every process of a run carries an environment marker and the kill finds them by it. Before it dies the job waits for the previous batch's counters: the control shows the next batch's offsets are logged before them every time, so without the wait a kill at point 1 could leave two writes missing. Each run has its own database, so killed runs go two at a time and the platform's tables are untouched. Point 2 is run at k = 1 and k = 2. Gaps are checked for the lake query too; nothing repairs the lake, so a crash there keeps `stream_loss_lake` red until the gap leaves the window.
- [x] M15: The showcase — a static site in `site/` (plain TypeScript and Vite, no framework, no backend, no trackers) on the repository's GitHub Pages, linked on the README's first line with a screenshot. It is an explorer of committed recordings and says so on the page: every figure is marked as recorded (with its date, command and, for the agent, the model) or derived in the page. `scripts/site_data.py` builds the site's JSON from `bench/results/m14-crash/`, `eval/results/agree.json`, the two warehouse reports and `tests/recordings/warehouse-executions.jsonl.gz`, and a unit test fails when the committed JSON is stale. Panel 1, the kill test: the visitor picks a crash point and steps or plays that run's timeline (batches, partition commits, the sink row, Spark's commit, the counters, the kill, the restart, the replayed batch), with events landed, rows absorbed by the key and events missing counted in the page from the trace and tested equal to the recorded totals; point 5 shows the lost late event before the fix and its recovery after. Beside it the headline (the points killed, events lost, and the one that hid a lost event) next to Spark's documented at-least-once guarantee for `foreachBatch`, and M5's 18 kills as recorded. Panel 2, the agent: the 40 warehouse questions filtered by agreed or differed and right or wrong, each with both passes' SQL and the rows PostgreSQL returned, the split (22 / 25 against 3 / 15) recomputed from the visible rows, BIRD's pooled 32 / 41 against 6 / 59 beside it marked exploratory, and one table row placing `qwen2.5-coder:7b`'s 37 / 100 (one call, with its interval) beside gpt-4-turbo's 36.0% from BIRD's published PostgreSQL table, with the difference in sample stated. A Playwright smoke test builds the site, picks a crash point, steps to the replay and checks the counts, then filters the questions and checks the split; it runs in the site's own path-filtered CI job. `pages.yml` deploys on pushes to `main` that touch `site/` or its data, with `timeout-minutes`, only `GITHUB_TOKEN` with `pages: write`, and `if: ${{ !github.event.repository.private }}` so it skips with a notice while the repository is private. Done when the built site passes the smoke test locally and in CI, the README links it with a screenshot, RELEASE.md and PLAN.md's Release section say what the maintainer must do (set Pages to deploy from Actions), and every headline number on the page is in RESULTS.md, while a trace's own offsets, counts and times link to the committed file they come from. If M14 is not merged by 2027-01-02, panel 1 ships from `bench/results/m5-bench/fault-stream-rep*.json` (each kill's batch, the checkpoint's offsets and commits, the rows absorbed), labelled as a per-kill summary, and gains the timeline when M14 lands.
  - *Changes made while building M15.* The timeline is a wall-clock strip of batches over a ledger with one row per batch and one column per write, because the point of the panel is which writes are missing. After the job exits, the late runs go on with what the platform did (the check, the DAG's plan, the pass), as recorded, so the event's recovery is on screen. The data script also reads M5's fault runs and the BIRD reports, for the headline rows. DuckDB-Wasm stays out, as decided in round 3: the rows each query returned are already recorded, and a second engine would answer in another dialect. The outside table has a third row, the best PostgreSQL score in BIRD's current table (89.0%, on its 2026 questions), because gpt-4-turbo alone would make a 2024 model look like the frontier. The CI job watches `site/` only: results reach the page through `site/src/data`, and `make check` fails while that is stale. "Green in CI" is met by the same `make site-check` run locally until the pull request's own run is seen.
- [x] M16: Tell the repair what PostgreSQL said — first, with no model: a committed script repeats the count above (48 statements, 15 with `diag.message_hint`, 44 with an owning table) against the databases `make bird` loads, and reads today's 45 chains from the replay (executed within two repairs or not, per variant and question); those numbers and the rule below are committed before any model call, and RESULTS.md's sentence that the model repaired from the message "with its hint" is corrected. Then two planner settings, off by default so every committed recording still replays: `+h` appends PostgreSQL's hint to the repair message, and `+o` also names the tables in the catalog that own a column of the missing name. Recorded executions gain the hint as an optional field, and the harness's memo of predictions (`Harness.predict`, keyed by the first request, which is the same in every arm) gains the repair setting, with a test that two arms of one variant do not share an outcome. `make eval PROVIDER=ollama MODEL=qwen2.5-coder:7b RECORD=1 RESUME=1` runs `full`, `full+a` and `full+v+f+a` on dev50 and holdout50 and `bm25-k4` on dev50, each as recorded, with `+h` and with `+h+o`: first drafts and unchanged repair messages replay from the recordings, so at most about 180 repair calls run (at the recorded median of 64 s, up to about three hours of CPU, $0). Rule, for each setting against today: a question improves if more of its chains end in a statement that executes within two repairs, and worsens if fewer do; the setting helps if an exact two-sided sign test over the questions that changed gives p < 0.05 in its favour; fewer than six changed questions cannot reach that and is reported as too few to tell; anything else is inconclusive. Done when RESULTS.md holds the hint and owner counts, the per-question table for each arm with the rule's verdict and the chain counts per variant beside it, execution accuracy per arm and variant with its paired change (stated beside the one question in 100 that `full`'s repairs buy today, and with the rescued chains that execute but are wrong counted), the added tokens per repair, each hypothesis answered, the benchmark's and the product's repair setting chosen by the rule, `make eval` in CI replaying the new runs verdict for verdict, and the model, its version and the wall time named.
  - *What M16 found, and changes made while building it.* Neither setting passed the rule, so both stay off: `+h` changed 4 questions (3 improved, 1 worsened, too few to tell), `+h+o` 11 (8 and 3, p = 0.23, inconclusive). 110 new replies were recorded, not 180, because the settings leave most requests as they were. A control was added to the pre-registration: ten recorded repairs asked again live, to see whether a reply depends on the machine that gives it. A live run now asks its requests grouped by system prompt, which changes the order of the calls and not the calls. Two tables were added after the run and are marked so: how often the first repair is the failed statement again (20 of 45 chains as recorded, 13 with the owners named), and accuracy by question (8 gained and 0 lost on the corrected track). The second is a hypothesis for a fresh sample and turns nothing on.

**Stretch (not required for any milestone):** a Trino dialect for the guard, so `/sql` can run guarded queries against the `iceberg` catalog; an Iceberg REST catalog (Polaris or Lakekeeper) in place of the JDBC catalog.
