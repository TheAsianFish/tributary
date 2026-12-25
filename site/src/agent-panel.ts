import {
  type AgentData,
  type Answer,
  type Filter,
  type Question,
  type Split,
  type Table,
  matches,
  split,
} from "./agent.ts";
import { choices, h, link, repository, source } from "./dom.ts";

const FIRST = "edits-first-ten-minutes-after-midnight";

export function agentPanel(data: AgentData): HTMLElement {
  const filter: Filter = { agreement: "all", plain: "all" };
  let selected = FIRST;

  const list = h("ul", { class: "questions", id: "questions" });
  const summary = h("p", { class: "summary", id: "shown", role: "status" });
  const detail = h("div", { class: "detail", id: "detail" });

  function render(): void {
    const shown = data.questions.filter((q) => matches(q, filter));
    if (!shown.some((q) => q.id === selected)) selected = shown[0]?.id ?? "";
    const right = shown.filter((q) => q.plain.right).length;
    summary.textContent = `Showing ${shown.length} of ${data.questions.length}. The plain prompt is right on ${right} / ${shown.length}.`;
    list.replaceChildren(...shown.map((q) => h("li", {}, item(q))));
    const question = shown.find((q) => q.id === selected);
    detail.replaceChildren(...(question ? [describe(question)] : []));
  }

  function item(q: Question): HTMLElement {
    const button = h(
      "button",
      { type: "button", "data-question": q.id, "aria-pressed": String(q.id === selected) },
      h("span", {}, q.question),
      h("small", {}, `${q.agreed ? "= agreed" : "≠ differed"} · ${mark(q.plain.right)}`),
    );
    button.addEventListener("click", () => {
      selected = q.id;
      for (const other of list.querySelectorAll("button")) {
        other.setAttribute("aria-pressed", String(other === button));
      }
      detail.replaceChildren(describe(q));
    });
    return button;
  }

  const update = (change: Partial<Filter>) => {
    Object.assign(filter, change);
    render();
  };
  render();

  return h(
    "section",
    { id: "agent" },
    h("h2", {}, "When two prompts disagree, doubt the answer"),
    h(
      "p",
      {},
      `The platform’s agent turns a question into SQL with ${data.model}, a small local model that says its confidence is “high” every time. ` +
        "Asking twice with different prompts is a better signal: compare the rows that come back.",
    ),
    splitTable(split(data.questions), data),
    source("counted here", `from the ${data.questions.length} questions below. The rule was fixed before the run.`),
    source(
      "recorded",
      `The BIRD column, by ${data.command}. It is exploratory: those runs suggested the idea, so they do not test it. `,
      link(repository("eval/results/agree.json"), "eval/results/agree.json"),
    ),
    h("h3", {}, "Read the answers"),
    h(
      "div",
      { class: "pickers" },
      choices(
        "agreement",
        "The two prompts",
        [
          ["all", "All"],
          ["agreed", "Agreed"],
          ["differed", "Differed"],
        ],
        filter.agreement,
        (agreement) => update({ agreement }),
      ),
      choices(
        "plain",
        "The plain prompt’s answer",
        [
          ["all", "All"],
          ["right", "Right"],
          ["wrong", "Wrong"],
        ],
        filter.plain,
        (plain) => update({ plain }),
      ),
    ),
    summary,
    h("div", { class: "browser" }, list, detail),
    source(
      "recorded",
      `SQL written by ${data.model} (plain prompt, committed ${data.recorded.plain}; second prompt, run ${data.recorded.second}) and the rows PostgreSQL returned. `,
      link(repository("tests/recordings/warehouse-executions.jsonl.gz"), "warehouse-executions.jsonl.gz"),
    ),
    outside(data),
  );
}

const mark = (right: boolean): string => (right ? "✓ right" : "✗ wrong");

const share = (right: number, wrong: number): string =>
  `${right} / ${right + wrong} (${Math.round((100 * right) / (right + wrong))}%)`;

function splitTable(counted: Split, data: AgentData): HTMLElement {
  const cells = (name: string, a: string, b: string) =>
    h("tr", {}, h("th", { scope: "row" }, name), h("td", {}, a), h("td", {}, b));
  const { bird, warehouse } = data;
  return h(
    "div",
    { class: "scroll" },
    h(
      "table",
      { class: "split", id: "split" },
      h("caption", {}, "How often the plain prompt’s answer is right"),
      h(
        "thead",
        {},
        h(
          "tr",
          {},
          h("td"),
          h("th", { scope: "col" }, `${data.questions.length} warehouse questions`),
          h("th", { scope: "col" }, "100 BIRD questions (exploratory)"),
        ),
      ),
      h(
        "tbody",
        {},
        cells(
          "Both prompts return the same rows",
          share(counted.agreed_right, counted.agreed_wrong),
          share(bird.agreed_right, bird.agreed_wrong),
        ),
        cells(
          "They differ, or the second does not answer",
          share(counted.differed_right, counted.differed_wrong),
          share(bird.differed_right, bird.differed_wrong),
        ),
        cells("One-sided Fisher p (recorded)", power(warehouse.p_one_sided), power(bird.p_one_sided)),
      ),
    ),
  );
}

function power(p: number): string {
  const [digits, exponent] = p.toExponential(1).split("e");
  const superscript = [...String(Number(exponent))].map((c) => (c === "-" ? "⁻" : "⁰¹²³⁴⁵⁶⁷⁸⁹"[Number(c)]));
  return `${digits} × 10${superscript.join("")}`;
}

function describe(q: Question): HTMLElement {
  return h(
    "article",
    {},
    h("h4", {}, q.question),
    h(
      "p",
      {},
      `${q.difficulty[0]?.toUpperCase()}${q.difficulty.slice(1)}. The two prompts `,
      h("strong", {}, q.agreed ? "returned the same rows" : q.second.result ? "returned different rows" : "differed: the second gave no answer"),
      q.agreed && !q.plain.right ? ", and both are wrong. Agreement cannot see a mistake every prompt makes." : ".",
    ),
    h(
      "div",
      { class: "answers" },
      answer("Plain prompt", q.plain),
      answer("With value hints and three examples", q.second),
      h("section", {}, h("h5", {}, "Reference answer"), rows(q.gold.result), code(q.gold.sql)),
    ),
  );
}

function answer(name: string, a: Answer): HTMLElement {
  const outcome =
    a.status === "answered"
      ? mark(a.right)
      : a.status === "failed"
        ? "✗ failed after its repairs"
        : "✗ said it cannot be answered";
  const repaired = a.status === "answered" && a.attempts > 1 ? `, after ${a.attempts - 1} repair${a.attempts > 2 ? "s" : ""}` : "";
  return h(
    "section",
    {},
    h("h5", {}, name),
    h("p", { class: a.right ? "good" : "bad" }, outcome + repaired),
    a.result ? rows(a.result) : null,
    a.error ? h("p", { class: "note" }, a.error) : null,
    a.sql ? code(a.sql) : null,
  );
}

const code = (sql: string): HTMLElement => h("pre", { tabindex: "0" }, h("code", {}, sql));

const rows = (table: Table): HTMLElement =>
  h(
    "div",
    { class: "scroll rows", tabindex: "0" },
    h(
      "table",
      {},
      h("thead", {}, h("tr", {}, ...table.columns.map((c) => h("th", { scope: "col" }, c)))),
      h(
        "tbody",
        {},
        ...table.rows.map((r) => h("tr", {}, ...r.map((v) => h("td", {}, v ?? h("em", {}, "null"))))),
      ),
    ),
  );

function outside(data: AgentData): HTMLElement {
  const { one_call: ours, baseline, current } = data;
  const percent = (value: number) => `${(100 * value).toFixed(1)}%`;
  const published = (row: typeof baseline, table: string) =>
    h(
      "tr",
      {},
      h("th", { scope: "row" }, `${row.system} (${table})`),
      h("td", {}, String(row.questions)),
      h("td", {}, `${row.percent.toFixed(1)}%`),
      h("td", {}, "not published"),
    );
  return h(
    "div",
    {},
    h("h3", {}, "Beside published numbers"),
    h(
      "div",
      { class: "scroll" },
      h(
        "table",
        { class: "split", id: "outside" },
        h("caption", {}, "BIRD Mini-Dev on PostgreSQL, execution accuracy, one model call per question"),
        h(
          "thead",
          {},
          h("tr", {}, ...["System", "Questions", "Accuracy", "95% interval"].map((c) => h("th", { scope: "col" }, c))),
        ),
        h(
          "tbody",
          {},
          h(
            "tr",
            {},
            h("th", { scope: "row" }, `${data.model} (this repository)`),
            h("td", {}, String(ours.total)),
            h("td", {}, `${ours.right} / ${ours.total} (${percent(ours.right / ours.total)})`),
            h("td", {}, `${percent(ours.low)}–${percent(ours.high)}`),
          ),
          published(baseline, "BIRD’s first table"),
          published(current, "BIRD’s current table, 2026 questions"),
        ),
      ),
    ),
    h(
      "p",
      {},
      `The small model is far behind today’s best. It cannot be told apart from ${baseline.system}, a model two years older: mine is a stratified sample of ${ours.total} of the ${baseline.questions} questions with my own prompt, on a later revision of the labels, ` +
        `and its interval contains ${baseline.percent.toFixed(1)}%. The current table uses revised questions, which I have not run.`,
    ),
    source(
      "recorded",
      "make eval, November 2026: ",
      link(repository("RESULTS.md#beside-birds-published-baselines"), "RESULTS.md"),
      ". Published rows: ",
      link(baseline.source, "bird-bench/mini_dev"),
      " and ",
      link(current.source, "birdsql/bird_mini_dev"),
      `, read ${baseline.read}.`,
    ),
  );
}
