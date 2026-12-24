import assert from "node:assert/strict";
import { test } from "node:test";
import { matches, split } from "./agent.ts";
import { agent } from "./data.ts";

test("the split counted from the questions is the recorded one", () => {
  const { p_one_sided: _, ...recorded } = agent.warehouse;
  assert.deepEqual(split(agent.questions), recorded);
});

test("the filters partition the questions", () => {
  const shown = (agreement: "agreed" | "differed", plain: "right" | "wrong") =>
    agent.questions.filter((q) => matches(q, { agreement, plain })).length;
  const { warehouse: w } = agent;
  assert.equal(shown("agreed", "right"), w.agreed_right);
  assert.equal(shown("differed", "wrong"), w.differed_wrong);
  assert.equal(
    shown("agreed", "right") + shown("agreed", "wrong") + shown("differed", "right") + shown("differed", "wrong"),
    agent.questions.length,
  );
});
