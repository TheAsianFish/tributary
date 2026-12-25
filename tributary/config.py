"""Configuration from the environment (prefix ``TRIBUTARY_``); see ``.env.example``."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from psycopg.conninfo import make_conninfo
from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LIVE_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SAMPLE = REPO_ROOT / "data/sample/recentchange.jsonl.gz"


def project_dir(package_root: Path = REPO_ROOT, cwd: Path | None = None) -> Path:
    """The checkout that the sample, dbt project and recordings defaults point into.

    Run from source, it is the repository this package sits in. Installed from a wheel
    the package is in site-packages, where none of them exist, so the current directory
    is used instead: ``pip install .`` and then the CLI run from a clone behaves the same
    as ``uv run`` from it.
    """
    if (package_root / "pyproject.toml").is_file() and (package_root / "tributary").is_dir():
        return package_root
    return cwd if cwd is not None else Path.cwd()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TRIBUTARY_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # Logging
    log_format: Literal["auto", "json", "console"] = "auto"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Kafka
    kafka_bootstrap: str = "localhost:9094"
    topic: str = "wiki.recentchange"
    topic_partitions: int = Field(default=3, ge=1)

    # PostgreSQL warehouse
    pg_host: str = "localhost"
    pg_port: int = 5432
    pg_database: str = "tributary"
    pg_user: str = "tributary"
    pg_password: SecretStr = SecretStr("tributary")

    # Producer
    sample_path: Path = Field(
        default_factory=lambda: project_dir() / "data/sample/recentchange.jsonl.gz"
    )
    produce_rate: float = Field(default=500.0, ge=0.0, description="events/s; 0 = unthrottled")
    live_url: str = LIVE_STREAM_URL
    user_agent: str = "tributary/0.1 (https://github.com/TheAsianFish/tributary)"

    # Spark stream job
    checkpoint_dir: Path = Path("spark-checkpoints/warehouse")
    watermark_delay: str = "10 minutes"
    # How far an event time may run ahead of its Kafka record time (seconds) before the
    # row is rejected as `future`. Empty: half the watermark delay (300 s for 10 min),
    # see tributary.events. A bound at or above the delay lets one bad record put the
    # watermark past the clock and drop every later real event; the job warns at start.
    max_future_skew_s: int | None = Field(default=None, ge=0)
    # The stream_loss check over ops.stream_progress: batches of the last N hours fail it
    # when more rows were dropped by the watermark than allowed (each one is a real event
    # lost for good), or when more than the fraction of their input was rejected.
    stream_check_window_hours: int = Field(default=24, ge=1)
    stream_max_dropped_rows: int = Field(default=0, ge=0)
    stream_max_rejected_fraction: float = Field(default=0.001, ge=0.0, le=1.0)
    # Both chosen by `make bench` (RESULTS.md, "Trigger interval and backpressure"): a 2 s
    # trigger halves p95 against 5 s at the replay rate for less CPU than 1 s; the cap bounds
    # a catch-up batch and, divided by the trigger, is the most the job can ever ingest
    # (50,000 events/s, above the sustained ceiling; the old 20,000 per 5 s capped it at 4,000).
    trigger_interval: str = "2 seconds"
    max_offsets_per_trigger: int = Field(default=100_000, ge=1)
    # Where the warehouse query writes: postgres (the product), or, for the scaling
    # benchmark's stage ceilings, python (rows handed to the Python workers and
    # discarded) and noop (Spark's noop sink: Kafka read, parse, dedup, no write).
    stream_sink: Literal["postgres", "python", "noop"] = "postgres"
    spark_master: str = "local[3]"
    # Maven coordinates resolved at start-up; empty when the jars are already on the
    # classpath (the stream image bakes them into /opt/spark/jars).
    spark_packages: str = ",".join(
        (
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3",
            "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0",
            "org.apache.iceberg:iceberg-aws-bundle:1.11.0",
            "org.postgresql:postgresql:42.7.14",
        )
    )

    # Lakehouse: the second streaming query writes lake.raw.recentchange (Iceberg).
    lake_enabled: bool = True
    lake_checkpoint_dir: Path = Path("spark-checkpoints/lake")
    # Every trigger commits a snapshot and at least one file per hour touched, so the
    # lake triggers less often than the warehouse query: fewer, larger files.
    lake_trigger_interval: str = "1 minute"
    # Per-trigger cap for the lake query: at one trigger a minute this is its ceiling
    # (33,000 events/s), set above what the warehouse query sustains on 4 vCPU.
    lake_max_offsets_per_trigger: int = Field(default=2_000_000, ge=1)
    s3_endpoint: str = "http://localhost:9000"
    s3_region: str = "us-east-1"
    s3_access_key: str = "tributary"
    s3_secret_key: SecretStr = SecretStr("tributary-dev-secret")
    lake_warehouse: str = "s3://lake/warehouse"
    # PostgreSQL schema holding the Iceberg JDBC catalog's two tables.
    iceberg_catalog_schema: str = "iceberg_catalog"
    # Snapshots and unreferenced files older than this are deleted by lake_maintenance.
    # The streaming sink finds its last committed batch by walking snapshot ancestry,
    # so this must stay far above any restart window; Trino's floor is set to match.
    lake_snapshot_retention: str = "1d"
    # Closed hours checked against the warehouse on each lake_maintenance run.
    reconcile_lookback_hours: int = Field(default=24, ge=1)
    # The lake may trail the warehouse by this much event time before it is flagged.
    lake_max_lag_minutes: int = Field(default=15, ge=1)

    # Trino (profile lakehouse)
    trino_host: str = "localhost"
    trino_port: int = 8081
    trino_user: str = "tributary"
    trino_lake_table: str = "iceberg.raw.recentchange"

    # Warehouse: dbt project and the published catalog the agent reads.
    dbt_project_dir: Path = Field(default_factory=lambda: project_dir() / "warehouse")
    # YAML/JSON mapping passed as --vars to every dbt run, e.g. '{freshness_severity: warn}'.
    dbt_vars: str = ""
    catalog_dir: Path = Path("catalog")
    # Read-only role for Trino's postgresql catalog (reads raw, staging, marts, ops).
    reader_user: str = "tributary_reader"
    reader_password: SecretStr = SecretStr("tributary_reader")
    # The agent's role: SELECT on the marts and the ops tables provenance reads, nothing
    # else, sessions read-only by default (tributary/sql/agent_role.sql).
    agent_user: str = "tributary_agent"
    agent_password: SecretStr = SecretStr("tributary_agent")

    # Agent: which model writes the SQL. ANTHROPIC_API_KEY is read by the SDK itself.
    provider: Literal["anthropic", "ollama", "fake"] = "anthropic"
    model: str = "claude-opus-5-5"
    anthropic_effort: Literal["low", "medium", "high", "xhigh", "max"] = "medium"
    ollama_url: str = "http://localhost:11434"
    ollama_model: str = "qwen2.5-coder:7b"
    # What the fake provider replays (and `make record` upserts into, by request fingerprint).
    recordings_path: Path = Field(
        default_factory=lambda: project_dir() / "tests/recordings/warehouse.jsonl"
    )
    # Relations the agent may read, as dbt schemas; everything else is blocked.
    agent_schemas: tuple[str, ...] = ("marts",)
    # Schema linking: which tables the planner sees per question (tributary/agent/linker.py).
    # full = every table; bm25 = the k best lexical matches; core is not implemented yet.
    agent_linker: Literal["full", "bm25", "core"] = "full"
    agent_link_k: int = Field(default=4, ge=1)
    # Planner features measured in M7 (RESULTS.md, "Agent quality"): value hints from the
    # value index, worked examples from the marts' dbt docs, self-consistency draws.
    agent_values: bool = False
    agent_examples: int = Field(default=0, ge=0, le=10)
    agent_votes: int = Field(default=1, ge=1, le=7)
    # Ask each question a second time with value hints and 3 worked examples, and report
    # whether the two passes returned the same rows (the answer is the first pass's).
    agent_second_pass: bool = False
    agent_max_repairs: int = Field(default=2, ge=0, le=5)
    # Tell a repair PostgreSQL's hint, and which tables own a column that does not exist
    # (RESULTS.md, M16).
    agent_repair_hint: bool = False
    agent_repair_owners: bool = False
    agent_row_cap: int = Field(default=1000, ge=1)
    agent_statement_timeout_ms: int = Field(default=10_000, ge=100)
    # Planner cost from EXPLAIN above which a query is refused before it runs: about
    # 500x the costliest of the 40 warehouse gold queries on the sample (2,068); a
    # cross join of fct_edits with itself is 10 M. Raise it with the data volume.
    agent_cost_ceiling: float = Field(default=1_000_000.0, gt=0)
    # Bytes of values (as text) a result may hold, counted by PostgreSQL before it sends
    # a row; a query past it fails as too_large. One row can be any size, so the row cap
    # alone does not bound the memory a result takes.
    agent_max_result_bytes: int = Field(default=8_388_608, ge=1)
    # A relation not rebuilt for this long is flagged as stale in answers.
    agent_stale_after_minutes: int = Field(default=120, ge=1)

    # BIRD Mini-Dev (`make bird`, `make eval`): its databases live in their own PostgreSQL
    # database on the warehouse server, one schema per BIRD database, read by its own role.
    bird_database: str = "bird"
    bird_user: str = "tributary_bird"
    bird_password: SecretStr = SecretStr("tributary_bird")
    bird_cache_dir: Path = Path.home() / ".cache" / "tributary" / "bird"

    # API: comma-separated keys accepted in X-API-Key. Empty = the API refuses to start.
    api_keys: SecretStr = SecretStr("")
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    # Per-key token bucket: `burst` requests at once, refilled at `per_minute`; 0 disables.
    # Per process: each uvicorn worker or replica keeps its own buckets.
    api_rate_limit_per_minute: int = Field(default=60, ge=0)
    api_rate_limit_burst: int = Field(default=10, ge=1)
    # Request bodies over this are refused with 413 before parsing.
    api_max_body_bytes: int = Field(default=64 * 1024, ge=1024)
    # /metrics without the API key (still exempt from the rate limit either way).
    api_metrics_public: bool = False
    # Serve /docs, /redoc and /openapi.json.
    api_docs: bool = False

    @property
    def agent_conninfo(self) -> str:
        """The agent's connection, as its restricted role (password included; never log it)."""
        return make_conninfo(
            host=self.pg_host,
            port=self.pg_port,
            dbname=self.pg_database,
            user=self.agent_user,
            password=self.agent_password.get_secret_value(),
        )

    @field_validator("max_future_skew_s", mode="before")
    @classmethod
    def _empty_skew_is_default(cls, value: object) -> object:
        # Compose passes an unset variable through as an empty string.
        return None if value == "" else value

    @property
    def watermark_delay_s(self) -> int:
        from tributary.lake.hours import parse_interval

        return int(parse_interval(self.watermark_delay).total_seconds())

    @property
    def future_skew_s(self) -> int:
        """The skew bound in force: the setting, or half the watermark delay."""
        from tributary.events import default_future_skew_s

        if self.max_future_skew_s is not None:
            return self.max_future_skew_s
        return default_future_skew_s(self.watermark_delay_s)

    @property
    def pg_conninfo(self) -> str:
        """libpq connection string, values quoted (password included; never log it)."""
        return make_conninfo(
            host=self.pg_host,
            port=self.pg_port,
            dbname=self.pg_database,
            user=self.pg_user,
            password=self.pg_password.get_secret_value(),
        )

    @property
    def iceberg_jdbc_url(self) -> str:
        """JDBC URL of the Iceberg catalog (credentials are passed separately)."""
        return (
            f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_database}"
            f"?currentSchema={self.iceberg_catalog_schema}"
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
