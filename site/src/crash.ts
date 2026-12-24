/**
 * What a recorded crash run says after its first n steps.
 *
 * Everything the kill-test panel counts comes from `stateAt`: it walks the
 * trace and adds up the rows PostgreSQL inserted and the rows its key turned
 * away. The totals the run recorded are never read here; crash.test.ts checks
 * that both agree.
 */

export type JobEvent = {
  ms: number;
  attempt: number;
  event:
    | "start"
    | "offsets_logged"
    | "batch_started"
    | "partition_committed"
    | "partitions_committed"
    | "progress_recorded"
    | "spark_committed"
    | "counters_due"
    | "counters_recorded"
    | "kill"
    | "exit";
  batch?: number;
  partition?: number;
  rows?: number;
  inserted?: number;
  input_rows?: number;
  dropped_by_watermark?: number;
  end_offsets?: number[];
};

/** What the platform did about a late event after the job had finished. */
export type AfterEvent =
  | {
      event: "check";
      status: "pass" | "fail";
      dropped: number;
      gaps: number | null;
      gap_records: number | null;
    }
  | { event: "plan"; passes: number }
  | { event: "pass"; records: number; recovered: number };

export type Step = JobEvent | AfterEvent;

export type Recorded = {
  expected: number;
  landed: number;
  absorbed: number;
  missing: number;
  missing_at_the_end: number;
  without_counters: number[];
  offsets_after_kill: number;
  commits_after_kill: number;
};

export type Run = {
  id: string;
  point: number;
  state: string;
  batch: number;
  started_at: string;
  commit: string;
  file: string;
  late_event: boolean;
  predicted_absorbed: number | null;
  recorded: Recorded;
  events: JobEvent[];
  aftermath: AfterEvent[];
};

export type CrashData = {
  command: string;
  partitions: number;
  predicted_at: string;
  runs: Run[];
  faults: {
    command: string;
    date: string;
    runs: number;
    kills: number;
    events: number;
    missing: number;
    duplicates: number;
  };
  spark: { quote: string; source: string; read: string };
};

/** `lost`: the job died before this write. A replayed batch makes it again in its second row. */
export type Cell =
  | { kind: "written"; rows?: number }
  | { kind: "absorbed"; rows: number }
  | { kind: "reused" }
  | { kind: "lost" };

export type State = {
  /** Rows inserted by the job, plus events a reconciliation pass wrote back. */
  landed: number;
  absorbed: number;
  /** Latest batch in the checkpoint's offset and commit logs; -1 before the first. */
  offsets: number;
  commits: number;
  killed: boolean;
  /** Batches Spark committed whose loss counters have not been written. */
  withoutCounters: number[];
  check: "pass" | "fail" | null;
  /** Writes so far, by row and column of the ledger (`cellKey`). */
  cells: Map<string, Cell>;
};

export const steps = (run: Run): Step[] => [...run.events, ...run.aftermath];

export const killStep = (run: Run): number => run.events.findIndex((e) => e.event === "kill");

/** The batches the restart ran a second time. */
export function replayedBatches(run: Run): Set<number> {
  const started = (attempt: number) =>
    run.events.flatMap((e) =>
      e.event === "batch_started" && e.attempt === attempt && e.batch !== undefined ? [e.batch] : [],
    );
  const first = new Set(started(1));
  return new Set(started(2).filter((b) => first.has(b)));
}

export type LedgerRow = { batch: number; replay: boolean };

/** One row per batch, and a second one for a batch that ran again. */
export function ledgerRows(run: Run): LedgerRow[] {
  const replayed = replayedBatches(run);
  const batches = new Set(run.events.flatMap((e) => (e.batch === undefined ? [] : [e.batch])));
  return [...batches]
    .sort((a, b) => a - b)
    .flatMap((batch) =>
      replayed.has(batch)
        ? [
            { batch, replay: false },
            { batch, replay: true },
          ]
        : [{ batch, replay: false }],
    );
}

export type Column = "offsets" | "sink_row" | "commit" | "counters" | `p${number}`;

export const columns = (partitions: number): Column[] => [
  "offsets",
  ...Array.from({ length: partitions }, (_, p): Column => `p${p}`),
  "sink_row",
  "commit",
  "counters",
];

export const cellKey = (row: LedgerRow, column: Column): string =>
  `${row.batch}${row.replay ? "r" : ""}:${column}`;

const COLUMN_OF: Partial<Record<JobEvent["event"], Column>> = {
  offsets_logged: "offsets",
  progress_recorded: "sink_row",
  spark_committed: "commit",
  counters_recorded: "counters",
};

/** The run after steps 0 to `last`, inclusive. */
export function stateAt(run: Run, partitions: number, last: number): State {
  const replayed = replayedBatches(run);
  const cells = new Map<string, Cell>();
  const committed = new Set<number>();
  const counted = new Set<number>();
  const state: State = {
    landed: 0,
    absorbed: 0,
    offsets: -1,
    commits: -1,
    killed: false,
    withoutCounters: [],
    check: null,
    cells,
  };
  for (const step of steps(run).slice(0, last + 1)) {
    if (step.event === "check") state.check = step.status;
    if (step.event === "pass") state.landed += step.recovered;
    if (step.event === "kill") {
      state.killed = true;
      const batch = step.batch ?? -1;
      // Whatever the batch had not written by now, this attempt never will.
      for (const column of columns(partitions)) {
        const key = cellKey({ batch, replay: false }, column);
        if (!cells.has(key)) cells.set(key, { kind: "lost" });
      }
    }
    if (!("batch" in step) || step.batch === undefined) continue;
    const row = { batch: step.batch, replay: step.attempt === 2 && replayed.has(step.batch) };
    if (step.event === "batch_started" && row.replay) {
      cells.set(cellKey(row, "offsets"), { kind: "reused" });
    }
    if (step.event === "partition_committed") {
      const { rows = 0, inserted = 0, partition = 0 } = step;
      state.landed += inserted;
      state.absorbed += rows - inserted;
      cells.set(
        cellKey(row, `p${partition}`),
        rows > inserted
          ? { kind: "absorbed", rows: rows - inserted }
          : { kind: "written", rows: inserted },
      );
    }
    const column = COLUMN_OF[step.event];
    if (column) cells.set(cellKey(row, column), { kind: "written" });
    if (step.event === "offsets_logged") state.offsets = Math.max(state.offsets, step.batch);
    if (step.event === "spark_committed") {
      state.commits = Math.max(state.commits, step.batch);
      committed.add(step.batch);
    }
    if (step.event === "counters_recorded") counted.add(step.batch);
  }
  state.withoutCounters = [...committed].filter((b) => !counted.has(b)).sort((a, b) => a - b);
  return state;
}

export const finalState = (run: Run, partitions: number): State =>
  stateAt(run, partitions, steps(run).length - 1);

const n = (value: number): string => value.toLocaleString("en-US");
const plural = (count: number, noun: string): string => `${n(count)} ${noun}${count === 1 ? "" : "s"}`;

/** One step in a sentence. */
export function narrate(run: Run, step: Step): string {
  switch (step.event) {
    case "check":
      if (step.status === "pass") {
        return step.gaps === null
          ? `The stream_loss check passes: ${n(step.dropped)} dropped rows reported. It does not look for missing counters.`
          : `The stream_loss check passes: ${plural(step.gaps, "uncovered gap")}.`;
      }
      return `The stream_loss check fails: ${plural(step.gaps ?? 0, "gap")} in the recorded offsets, ${n(step.gap_records ?? 0)} records read by a batch with no counters.`;
    case "plan":
      return step.passes === 0
        ? "Airflow plans no reconciliation pass. Nobody is told that an event is missing."
        : "Airflow plans a reconciliation pass, from the start of the gap to the last offset the job committed.";
    case "pass":
      return `The pass reads ${n(step.records)} records from Kafka and writes ${plural(step.recovered, "missing event")} back.`;
    default:
      return narrateJob(run, step);
  }
}

function narrateJob(run: Run, e: JobEvent): string {
  const batch = `Batch ${e.batch}`;
  switch (e.event) {
    case "start":
      return e.attempt === 1 ? "The stream job starts." : "The job starts again on the same checkpoint.";
    case "offsets_logged":
      return `${batch}: Spark logs which Kafka offsets it will read (up to record ${n((e.end_offsets ?? []).reduce((a, b) => a + b, 0))} of the topic).`;
    case "batch_started":
      return e.attempt === 2 && replayedBatches(run).has(e.batch ?? -1)
        ? `${batch} has offsets but no commit, so Spark runs it again from the same offsets.`
        : `${batch} starts.`;
    case "partition_committed": {
      const rows = e.rows ?? 0;
      const inserted = e.inserted ?? 0;
      return rows > inserted
        ? `${batch}, partition ${e.partition}: ${n(rows)} rows offered again, ${n(rows - inserted)} absorbed by the primary key, ${n(inserted)} inserted.`
        : `${batch}, partition ${e.partition}: ${n(inserted)} rows committed to PostgreSQL.`;
    }
    case "partitions_committed":
      return `${batch}: every partition is in PostgreSQL.`;
    case "progress_recorded":
      return `${batch}: the sink writes its row in ops.stream_progress.`;
    case "spark_committed":
      return `${batch}: Spark writes its commit file. The batch will never run again.`;
    case "counters_due":
      return `${batch}: Spark reports progress; its loss counters are about to be written.`;
    case "counters_recorded":
      return `${batch}: loss counters written (${n(e.dropped_by_watermark ?? 0)} rows dropped by the watermark).`;
    case "kill":
      return `SIGKILL to every process of the job, in batch ${e.batch}. State left behind: ${stateName(run)}.`;
    case "exit":
      return e.attempt === 1 ? "The job is gone." : "The topic is drained and the job exits.";
  }
}

const POINT_5 = "Spark's commit written, the counters not";

/** The late runs' recorded state says "the same, ..."; on its own, name what is the same. */
export const stateName = (run: Run): string => (run.late_event ? POINT_5 : run.state);

/** What the finished run shows, from its counts alone. */
export function verdict(run: Run, end: State): { good: boolean; text: string } {
  const missing = run.recorded.expected - end.landed;
  if (missing > 0) {
    return {
      good: false,
      text: `${plural(missing, "event")} lost, and the check is ${end.check === "pass" ? "green: nothing in the platform knows" : "red"}.`,
    };
  }
  if (run.late_event) {
    return { good: true, text: "The missing counters turned the check red, and the lost event was written back." };
  }
  const gone = end.withoutCounters;
  return {
    good: true,
    text:
      `Every event is in the table once. ` +
      (gone.length > 0
        ? `But batch ${gone.join(", ")} has no loss counters. Pick a run with a late event to see what that hid.`
        : end.absorbed > 0
          ? `The replay offered ${n(end.absorbed)} rows that were already there, and the key absorbed them.`
          : `The batch had written nothing, so its replay had nothing to absorb.`),
  };
}
