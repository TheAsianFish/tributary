.PHONY: check fmt lint typecheck test test-integration test-warehouse test-live up up-lakehouse up-airflow up-api down logs demo-data sample-stats dbt eval-guard eval-guard-diff eval-guard-db eval-warehouse eval-agree record serve bird eval eval-link results bench bench-scale bench-query bench-results dist bench-skew bench-poison bench-late bench-crash site-data site site-check

check: ## The quality gate (CI runs exactly this)
	uv run ruff format --check .
	uv run ruff check .
	uv run mypy
	uv run pytest

fmt:
	uv run ruff format .
	uv run ruff check --fix .

lint:
	uv run ruff check .

typecheck:
	uv run mypy

test: ## Unit tests (offline)
	uv run pytest

up: ## Kafka, PostgreSQL, MinIO and the stream job, without the sample replay
	docker compose up -d --build --wait postgres kafka minio lake-init stream

up-lakehouse: up ## ... plus Trino
	docker compose --profile lakehouse up -d --wait trino

up-airflow: up ## ... plus the Airflow scheduler, DAG processor and UI (localhost:8080)
	docker compose --profile airflow up -d --build --wait

up-api: ## ... plus the API on localhost:8000 (needs TRIBUTARY_API_KEYS)
	@test -n "$$TRIBUTARY_API_KEYS" || { echo "set TRIBUTARY_API_KEYS first"; exit 1; }
	$(MAKE) up-airflow
	docker compose --profile api up -d --build --wait api

down: ## Stop everything and delete the volumes (topic, tables, lake, checkpoints)
	docker compose --profile lakehouse --profile airflow --profile api --profile ollama down -v

logs:
	docker compose logs -f stream producer

test-integration: ## Needs `make up` first
	uv run pytest tests/integration -m integration
	@# A crash that Compose restarted would pass the tests from the checkpoint; refuse that.
	@restarts=$$(docker inspect -f '{{.RestartCount}}' $$(docker compose ps -q stream)); \
	test "$$restarts" = 0 || { echo "stream job restarted $$restarts time(s)"; exit 1; }

dbt: ## Build and test the warehouse (seeds, staging, marts, quality tests)
	uv run dbt build --project-dir warehouse --profiles-dir warehouse

test-warehouse: ## dbt and DAG tests against PostgreSQL alone (TRIBUTARY_PG_*)
	uv run pytest tests/warehouse -m warehouse

test-live: ## The provider against the real Anthropic API (skipped without ANTHROPIC_API_KEY)
	uv run pytest tests/live -m live

demo-data: ## Re-capture the committed sample from the live stream (~45 min)
	uv run tributary sample capture --count 50000

sample-stats:
	uv run tributary sample stats

PROVIDER ?= fake

eval-guard: ## Guard suite: every unsafe statement blocked, no warehouse gold query blocked (offline)
	uv run python -m eval.guard_eval

eval-guard-db: ## The unsafe suite with the guard off: what the agent's role alone refuses (disposable DB!)
	uv run python -m eval.guard_db

GUARD_DIFF_DIR ?= eval/results/guard-diff
GUARD_FIXES := field_notation function_alias alias_intersection relation_alias

eval-guard-diff: ## Differential oracle: generated spellings through the guard, resolved by PostgreSQL (~30 min)
	uv run python -m eval.guard.differential run --label current --output-dir $(GUARD_DIFF_DIR)
	for fix in $(GUARD_FIXES); do \
		uv run python -m eval.guard.differential run --label without-$$fix --disable $$fix \
			--no-gold --output-dir $(GUARD_DIFF_DIR) || exit 1; \
	done

eval-warehouse: ## The 40 warehouse questions (PROVIDER=fake replays recordings); needs PostgreSQL
	uv run python -m eval.warehouse_eval --provider $(PROVIDER)

record: ## Re-record the 40 questions' model calls and database executions (PROVIDER=anthropic|ollama)
	@test "$(PROVIDER)" != fake || { echo "make record PROVIDER=anthropic (or ollama)"; exit 1; }
	uv run python -m eval.warehouse_eval --provider $(PROVIDER) --record --record-executions

# BIRD Mini-Dev (M4). `make bird` needs PostgreSQL (`docker compose up -d postgres`);
# `make eval` with PROVIDER=fake replays recorded model calls and database executions and
# needs neither a model nor a database (CI runs it): every committed run, each on its own subset.
VARIANTS ?=
TRACKS ?= official,corrected
SUBSET ?= dev50
BIRD_RUNS = $(sort $(wildcard eval/results/bird-*-ollama-*.json eval/results/bird-*-anthropic-*.json))

bird: ## Download BIRD Mini-Dev, load it into PostgreSQL, verify every gold query, index values (~3 min)
	uv run python -m eval.bird.load
	uv run python -m eval.bird.values

eval: ## BIRD execution accuracy (PROVIDER=fake replays every recorded run; ollama|anthropic run live, RECORD=1 stores)
ifeq ($(PROVIDER),fake)
	@set -e; for run in $(BIRD_RUNS); do \
		echo "== replay $$run"; \
		uv run python -m eval.bird.run --provider fake --recorded $$run $(if $(VARIANTS),--variants $(VARIANTS)); \
	done
else
	uv run python -m eval.bird.run --provider $(PROVIDER) $(if $(VARIANTS),--variants $(VARIANTS)) \
		--tracks $(TRACKS) --subset $(SUBSET) $(if $(MODEL),--model $(MODEL)) $(if $(RECORD),--record) $(if $(RESUME),--resume)
endif
	uv run python -m eval.bird.report $(if $(filter fake,$(PROVIDER)),--check)
	uv run python -m eval.bird.repair $(if $(filter fake,$(PROVIDER)),--check)

eval-agree: ## Agreement of two prompt passes against correctness (offline; replays both passes)
	uv run python -m eval.agree

eval-link: ## Schema-linking recall and precision on BIRD, full vs bm25 (offline)
	uv run python -m eval.bird.link_eval
	uv run python -m eval.bird.link_eval --track corrected

results: ## Re-render RESULTS.md's BIRD tables from eval/results/
	uv run python -m eval.bird.report

serve: ## The API on localhost:8000 (needs TRIBUTARY_API_KEYS)
	uv run tributary serve

# Ingest benchmarks (M5). Both drive the Compose stack from the host, kill and recreate
# its containers and write bench/results/; run them on a stack you can throw away
# (`make down` afterwards). A rerun skips every unit whose result file exists.
BENCH_REPS ?= 3

bench: ## Exactly-once under SIGKILL, latency, trigger/backpressure tuning, freshness (~1 h)
	$(MAKE) up-lakehouse up-airflow
	uv run python -m bench.ingest --reps $(BENCH_REPS)
	uv run python -m bench.report

bench-scale: ## Sustained events/s, p95 and the bottleneck at 1, 3 and 6 partitions (~2 h)
	$(MAKE) up
	uv run python -m bench.scale --reps $(BENCH_REPS)
	uv run python -m bench.report

# Query engines (M6): PostgreSQL vs Trino over PostgreSQL vs Trino over Iceberg. Generates
# bench.events_<N> in both stores, recreates PostgreSQL, MinIO and Trino under
# bench/compose.query.yaml's memory limits, stops the stream job, and restarts the engines
# for the cold runs (dropping the host page cache through `sudo -n` where allowed).
SCALE ?= 1m,20m
RUNS ?= 10

bench-query: ## Latency per query, engine and scale (warm and cold), pruning by layout (~3 h)
	$(MAKE) up-lakehouse
	docker compose build stream
	uv run python -m bench.query --scales $(SCALE) --runs $(RUNS)
	uv run python -m bench.report

bench-skew: ## Loss against one future-stamped event's skew, Spark local mode on the sample (no Compose; ~20 min)
	uv run python -m bench.skew all
	uv run python -m bench.report

ARM ?= after
bench-poison: ## One event 23 h ahead in 50,000 on a fresh Compose stack, both sinks; ARM=before runs the old one-day bound (deletes volumes; ~15 min)
	$(MAKE) down
	TRIBUTARY_MAX_FUTURE_SKEW_S=$(if $(filter before,$(ARM)),86400,) $(MAKE) up-lakehouse
	uv run python -m bench.faults poison --arm $(ARM)
	uv run python -m bench.report

bench-late: ## The sample replayed twice, then 50,000 events with 100 late, 2 rejected; ARM=after reconciles every 30 s (deletes volumes; ~25 min)
	$(MAKE) down
	$(MAKE) up-lakehouse
	uv run python -m bench.late run --arm $(ARM)

bench-crash: ## The warehouse batch killed between each pair of the job's own writes (PostgreSQL and Kafka in Compose, Spark on the host, Java 17; ~8 min)
	docker compose up -d --wait postgres kafka
	uv run python -m bench.crash run
	uv run python -m bench.report

bench-results: ## Re-render RESULTS.md's ingest and query tables from bench/results/
	uv run python -m bench.report

dist: ## Build the sdist and wheel into dist/, twine-check them, smoke-test the wheel in a clean venv
	scripts/check_dist.sh

site-data: ## Rebuild the showcase's data (site/src/data) from the committed results
	uv run python -m scripts.site_data

site/node_modules: site/package.json site/package-lock.json
	npm --prefix site ci
	@touch $@

site: site/node_modules ## Build the showcase into site/dist (Node 22.18 or newer)
	npm --prefix site run build

site-check: site/node_modules ## Type-check, test and build the showcase, then drive it in Chromium
	npm --prefix site run typecheck
	npm --prefix site test
	npm --prefix site run build
	cd site && npx playwright install --only-shell chromium
	npm --prefix site run smoke
