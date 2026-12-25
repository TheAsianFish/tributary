import {
  type Cell,
  type Column,
  type CrashData,
  type JobEvent,
  type Run,
  type State,
  cellKey,
  columns,
  finalState,
  killStep,
  ledgerRows,
  narrate,
  replayedBatches,
  stateAt,
  stateName,
  steps,
  verdict,
} from "./crash.ts";
import { choices, h, link, number, repository, source } from "./dom.ts";

const FIRST = "partition-2";
const PLAY_MS = 170;

const heading = (column: Column): string =>
  ({ offsets: "offsets", sink_row: "sink row", commit: "commit", counters: "loss counters" })[
    column as string
  ] ?? `partition ${column.slice(1)}`;

function label(run: Run): string {
  if (run.late_event) return run.id === "late-before" ? "Before the fix" : "After the fix";
  return `${run.point}. ${run.state[0]?.toUpperCase()}${run.state.slice(1)}`;
}

export function crashPanel(data: CrashData): HTMLElement {
  const body = h("div");
  let stop = () => {};
  const show = (id: string) => {
    stop();
    const run = data.runs.find((r) => r.id === id);
    if (!run) return;
    const view = replay(run, data);
    stop = view.stop;
    body.replaceChildren(view.element);
  };
  const pick = (runs: Run[], legend: string) =>
    choices("run", legend, runs.map((r) => [r.id, label(r)] as const), FIRST, show);
  show(FIRST);

  return h(
    "section",
    { id: "kill-test" },
    h("h2", {}, "Kill the job between two of its writes"),
    h(
      "p",
      {},
      `One batch of events makes ${columns(data.partitions).length} writes, some to PostgreSQL and some to Spark’s checkpoint, and no transaction covers them all. ` +
        "Pick where the job was killed (SIGKILL, in batch 4), then watch the restart sort it out.",
    ),
    h(
      "div",
      { class: "pickers" },
      pick(
        data.runs.filter((r) => !r.late_event),
        "Killed after this write",
      ),
      pick(
        data.runs.filter((r) => r.late_event),
        "Point 5 again, with one event 15 minutes late in batch 4",
      ),
    ),
    body,
    headline(data),
  );
}

type View = { element: HTMLElement; stop: () => void };

function replay(run: Run, data: CrashData): View {
  const all = steps(run);
  const kill = killStep(run);
  const last = all.length - 1;
  let at = kill;
  let timer: number | undefined;

  const ledger = ledgerTable(run, data.partitions);
  const strip = timeStrip(run, (step) => go(step));
  const narration = h("p", { class: "narration", id: "narration", "aria-live": "polite" });
  const clock = h("span", { class: "clock" });
  const outcome = h("div", { class: "outcome", id: "outcome" });
  const tiles = {
    landed: tile("landed", "Events in PostgreSQL"),
    absorbed: tile("absorbed", "Replayed rows the primary key absorbed"),
    missing: tile("missing", "Not in PostgreSQL yet"),
    checkpoint: tile("checkpoint", "Last batch in the checkpoint: offsets / commits"),
  };

  const slider = h("input", {
    type: "range",
    min: "0",
    max: String(last),
    "aria-label": "Step of the recorded run",
  });
  slider.addEventListener("input", () => go(Number(slider.value)));

  const button = (text: string, onClick: () => void) => {
    const b = h("button", { type: "button" }, text);
    b.addEventListener("click", onClick);
    return b;
  };
  const play = button("", () => (timer === undefined ? start() : pause()));
  play.classList.add("primary");
  const back = button("Step back", () => go(at - 1));
  const forward = button("Step", () => go(at + 1));
  const toKill = button("Go to the kill", () => go(kill));
  const toEnd = button("Go to the end", () => go(last));

  function start(): void {
    if (at === last) at = kill;
    timer = window.setInterval(() => {
      at += 1;
      if (at >= last) pause();
      else render();
    }, PLAY_MS);
    render();
  }
  function pause(): void {
    window.clearInterval(timer);
    timer = undefined;
    render();
  }
  function go(step: number): void {
    at = Math.min(last, Math.max(0, step));
    pause();
  }

  function render(): void {
    const playing = timer !== undefined;
    const step = all[at];
    if (!step) return;
    const state = stateAt(run, data.partitions, at);
    const outstanding = run.recorded.expected - state.landed;
    const jobDone = at >= run.events.length - 1;
    tiles.landed.set(number(state.landed), `of ${number(run.recorded.expected)}`);
    tiles.absorbed.set(
      number(state.absorbed),
      run.predicted_absorbed === null
        ? ""
        : `predicted before the kill: ${number(run.predicted_absorbed)}`,
    );
    tiles.missing.label.textContent = jobDone ? "Events missing" : "Not in PostgreSQL yet";
    tiles.missing.set(number(outstanding), "");
    tiles.missing.element.classList.toggle("bad", jobDone && outstanding > 0);
    tiles.checkpoint.set(`${dash(state.offsets)} / ${dash(state.commits)}`, "");
    ledger.paint(state);
    strip.paint(at);
    // Read each step out when stepping, not seventy of them during playback.
    narration.setAttribute("aria-live", playing ? "off" : "polite");
    narration.textContent = narrate(run, step);
    narration.classList.toggle("kill", step.event === "kill");
    const time = "ms" in step ? `${(step.ms / 1000).toFixed(1)} s` : "after the run";
    clock.textContent = `Step ${at + 1} of ${all.length}, ${time}`;
    slider.value = String(at);
    slider.setAttribute("aria-valuetext", narration.textContent);
    play.textContent = playing ? "Pause" : at === last ? "Play the recovery again" : "Play the recovery";
    back.disabled = at === 0;
    forward.disabled = at === last;
    outcome.replaceChildren(...(at === last ? ending(run, state) : []));
  }
  render();

  const element = h(
    "div",
    { class: "replay", "data-run": run.id },
    h(
      "p",
      { class: "run-note" },
      run.late_event
        ? "Spark’s watermark drops the late event, by design, and only batch 4’s loss counters would have said so. The job died before writing them."
        : `${stateName(run)[0]?.toUpperCase()}${stateName(run).slice(1)}: that is what the kill left behind.`,
    ),
    h("div", { class: "controls" }, play, back, forward, toKill, toEnd, clock),
    strip.element,
    slider,
    narration,
    h("div", { class: "tiles" }, ...Object.values(tiles).map((t) => t.element)),
    outcome,
    h("div", { class: "scroll" }, ledger.element),
    legend(),
    source("counted here", "The four counters add up the trace’s rows as you step."),
    source(
      "recorded",
      `The trace: every time and row count, from ${data.command} on ${run.started_at.slice(0, 10)} (commit ${run.commit}). `,
      link(repository(run.file), run.file),
    ),
  );
  return { element, stop: () => window.clearInterval(timer) };
}

const dash = (batch: number): string => (batch < 0 ? "–" : String(batch));

function tile(id: string, text: string) {
  const label = h("div", { class: "label" }, text);
  const value = h("div", { class: "value", "data-count": id });
  const note = h("div", { class: "note" });
  return {
    element: h("div", { class: "tile" }, label, value, note),
    label,
    set(v: string, n: string) {
      value.textContent = v;
      note.textContent = n;
    },
  };
}

function ending(run: Run, end: State): HTMLElement[] {
  const { good, text } = verdict(run, end);
  const same =
    end.absorbed === run.recorded.absorbed &&
    run.recorded.expected - end.landed === run.recorded.missing_at_the_end;
  return [
    h("p", { class: good ? "good" : "bad" }, h("strong", {}, good ? "✓ Recovered. " : "✗ Lost. "), text),
    h(
      "p",
      { class: "note" },
      same
        ? "These counts equal the totals the run itself recorded."
        : "These counts differ from the totals the run recorded.",
    ),
  ];
}

// ------------------------------------------------------------------ the ledger

function ledgerTable(run: Run, partitions: number) {
  const all = columns(partitions);
  const cells = new Map<string, HTMLTableCellElement>();
  const rows = ledgerRows(run).map((row) => {
    const killed = row.batch === run.batch;
    const name = row.replay ? `Batch ${row.batch}, replayed` : `Batch ${row.batch}`;
    return h(
      "tr",
      killed ? { class: "killed-batch" } : {},
      h("th", { scope: "row" }, name),
      ...all.map((column) => {
        const td = h("td");
        cells.set(cellKey(row, column), td);
        return td;
      }),
    );
  });
  const group = (span: number, text: string) =>
    h("th", { colspan: String(span), scope: "colgroup" }, text);
  const element = h(
    "table",
    { class: "ledger" },
    h("caption", {}, "Every write of the run, in the order a batch makes them"),
    h(
      "thead",
      {},
      h(
        "tr",
        {},
        h("td"),
        group(1, "Checkpoint"),
        group(partitions, "PostgreSQL, rows"),
        group(1, "PostgreSQL"),
        group(1, "Checkpoint"),
        group(1, "PostgreSQL"),
      ),
      h("tr", {}, h("td"), ...all.map((c) => h("th", { scope: "col" }, heading(c)))),
    ),
    h("tbody", {}, ...rows),
  );
  return {
    element,
    paint(state: State) {
      for (const [key, td] of cells) {
        const cell = state.cells.get(key);
        td.className = cell?.kind ?? "";
        td.textContent = cell ? cellText(cell) : "";
      }
    },
  };
}

function cellText(cell: Cell): string {
  switch (cell.kind) {
    case "written":
      return cell.rows === undefined ? "✓" : number(cell.rows);
    case "absorbed":
      return `${number(cell.rows)} absorbed`;
    case "reused":
      return "same";
    case "lost":
      return "✗ not written";
  }
}

const legend = (): HTMLElement =>
  h(
    "ul",
    { class: "legend" },
    h("li", {}, h("span", { class: "swatch written" }), "written"),
    h("li", {}, h("span", { class: "swatch absorbed" }), "offered again, absorbed by the primary key"),
    h("li", {}, h("span", { class: "swatch lost" }), "not written when the job died"),
  );

// -------------------------------------------------------------- the time strip

/** The run on a wall-clock axis: a bar per batch, the kill, the restart. Click to seek. */
function timeStrip(run: Run, seek: (step: number) => void) {
  const end = run.events.at(-1)?.ms ?? 1;
  const percent = (ms: number) => `${((100 * ms) / end).toFixed(2)}%`;
  const place = (element: HTMLElement, from: number, to: number) => {
    element.style.left = percent(from);
    element.style.width = percent(to - from);
    return element;
  };
  const replayed = replayedBatches(run);
  const kill = run.events[killStep(run)]?.ms ?? 0;
  const restarted = run.events.find((e) => e.event === "batch_started" && e.attempt === 2)?.ms ?? kill;

  const bars = run.events
    .filter((e) => e.event === "batch_started")
    .map((started) => {
      const finished = run.events.find(
        (e): e is JobEvent =>
          e.batch === started.batch &&
          e.attempt === started.attempt &&
          (e.event === "spark_committed" || e.event === "kill"),
      );
      const replay = started.attempt === 2 && replayed.has(started.batch ?? -1);
      const bar = h("div", { class: replay ? "bar again" : "bar" }, String(started.batch));
      return place(bar, started.ms, finished?.ms ?? kill);
    });
  const head = h("div", { class: "head" });
  const mark = place(h("div", { class: "kill-mark" }, h("span", {}, "✗ killed")), kill, kill);
  const lane = h(
    "div",
    { class: "lane" },
    place(h("div", { class: "down" }, "restarting"), kill, restarted),
    ...bars,
    mark,
    head,
  );
  lane.addEventListener("click", (click) => {
    const box = lane.getBoundingClientRect();
    const ms = ((click.clientX - box.left) / box.width) * end;
    seek(Math.max(0, run.events.findLastIndex((e) => e.ms <= ms)));
  });
  const element = h(
    "div",
    { class: "strip", "aria-hidden": "true" },
    lane,
    h("div", { class: "axis" }, h("span", {}, "0 s"), h("span", {}, "batches on the recorded clock"), h("span", {}, `${Math.round(end / 1000)} s`)),
  );
  return {
    element,
    paint(step: number) {
      head.style.left = percent(run.events[step]?.ms ?? end);
    },
  };
}

// ---------------------------------------------------------------- the headline

function headline(data: CrashData): HTMLElement {
  const ends = data.runs.map((run) => ({ run, end: finalState(run, data.partitions) }));
  const missing = ({ run, end }: (typeof ends)[number]) => run.recorded.expected - end.landed;
  const onTime = ends.filter(({ run }) => !run.late_event);
  const points = new Set(onTime.map(({ run }) => run.point)).size;
  const lost = onTime.reduce((sum, e) => sum + missing(e), 0);
  const hidden = ends.find((e) => e.run.id === "late-before");
  const fixed = ends.find((e) => e.run.id === "late-after");
  const events = onTime[0]?.run.recorded.expected ?? 0;
  const { faults, spark } = data;
  return h(
    "div",
    { class: "scroll" },
    h(
      "table",
      { class: "headline", id: "crash-headline" },
      h("caption", {}, "What Spark promises, and what the kills showed"),
      h(
        "tbody",
        {},
        row(
          "Spark’s guarantee",
          `“${spark.quote}”`,
          source("recorded", link(spark.source, "Spark 4.1.3 documentation"), `, read ${spark.read}. Exactly-once is left to the job.`),
        ),
        row(
          `${onTime.length} kills at ${points} points`,
          `${number(lost)} of ${number(events)} events lost in each run`,
          source("counted here", "from the traces above. A duplicate is impossible by the primary key, so loss is what this could have shown."),
        ),
        row(
          "The point that hid a loss",
          `${hidden ? missing(hidden) : ""} late event lost with the check green; ${fixed ? missing(fixed) : ""} after the fix`,
          source("counted here", "from the two late-event traces. The fix treats a gap in the recorded offsets as an unknown loss."),
        ),
        row(
          `${faults.kills} kills of the whole job or the broker, mid-stream`,
          `${number(faults.missing)} of ${number(faults.events)} events lost, ${number(faults.duplicates)} duplicated, over ${faults.runs} runs`,
          source("recorded", `${faults.command}, ${faults.date}, PostgreSQL and Iceberg. `, link(repository("RESULTS.md#exactly-once-with-the-job-and-the-broker-killed"), "RESULTS.md")),
        ),
      ),
    ),
  );
}

const row = (name: string, finding: string, from: HTMLElement): HTMLElement =>
  h("tr", {}, h("th", { scope: "row" }, name), h("td", {}, h("p", {}, finding), from));
