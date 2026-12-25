import assert from "node:assert/strict";
import { test } from "node:test";
import { cellKey, finalState, killStep, replayedBatches, stateAt, steps } from "./crash.ts";
import { crash } from "./data.ts";

const run = (id: string) => {
  const found = crash.runs.find((r) => r.id === id);
  assert.ok(found, id);
  return found;
};

for (const r of crash.runs) {
  test(`${r.id}: the page's counts equal the totals the run recorded`, () => {
    const job = stateAt(r, crash.partitions, r.events.length - 1);
    assert.equal(job.landed, r.recorded.landed);
    assert.equal(job.absorbed, r.recorded.absorbed);
    assert.equal(r.recorded.expected - job.landed, r.recorded.missing);
    assert.deepEqual(job.withoutCounters, r.recorded.without_counters);
    const end = finalState(r, crash.partitions);
    assert.equal(r.recorded.expected - end.landed, r.recorded.missing_at_the_end);
    if (r.predicted_absorbed !== null) assert.equal(end.absorbed, r.predicted_absorbed);
  });

  test(`${r.id}: the checkpoint at the kill is the one read from disk`, () => {
    // The offset log can gain an entry between the kill and the exit, so read it at the exit.
    const gone = r.events.findIndex((e) => e.event === "exit");
    const state = stateAt(r, crash.partitions, gone);
    assert.equal(state.offsets, r.recorded.offsets_after_kill);
    assert.equal(state.commits, r.recorded.commits_after_kill);
  });
}

test("a batch killed between partitions keeps what it wrote and replays the rest", () => {
  const r = run("partition-2");
  const at = (step: number, replay: boolean, column: "p1" | "p2" | "commit") =>
    stateAt(r, crash.partitions, step).cells.get(cellKey({ batch: r.batch, replay }, column))?.kind;
  const kill = killStep(r);
  assert.equal(at(kill - 1, false, "p2"), undefined);
  assert.equal(at(kill, false, "p1"), "written");
  assert.equal(at(kill, false, "p2"), "lost");
  const end = steps(r).length - 1;
  assert.equal(at(end, true, "p1"), "absorbed");
  assert.equal(at(end, true, "p2"), "written");
  assert.equal(at(end, true, "commit"), "written");
});

test("a batch with its commit file is not replayed and its counters stay missing", () => {
  const r = run("spark-committed");
  assert.equal(replayedBatches(r).size, 0);
  const cell = finalState(r, crash.partitions).cells.get(
    cellKey({ batch: r.batch, replay: false }, "counters"),
  );
  assert.deepEqual(cell, { kind: "lost" });
});

test("the late event stays lost before the fix and comes back after it", () => {
  const before = finalState(run("late-before"), crash.partitions);
  const after = finalState(run("late-after"), crash.partitions);
  const checks = (id: string) => {
    const r = run(id);
    return steps(r).flatMap((s, i) => (s.event === "check" ? [stateAt(r, crash.partitions, i).check] : []));
  };
  assert.deepEqual(checks("late-before"), ["pass"]);
  assert.deepEqual(checks("late-after"), ["fail", "pass"]);
  assert.deepEqual([before.landed, before.check], [50_000, "pass"]);
  assert.deepEqual([after.landed, after.check], [50_001, "pass"]);
});
