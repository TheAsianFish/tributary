import { type Page, expect, test } from "@playwright/test";

const count = (page: Page, id: string) => page.locator(`[data-count="${id}"]`);
const button = (page: Page, name: string) => page.getByRole("button", { name, exact: true });
const pick = (page: Page, text: string) => page.locator("label", { hasText: text }).click();

let problems: string[] = [];

test.beforeEach(async ({ page }) => {
  problems = [];
  page.on("pageerror", (error) => problems.push(error.message));
  page.on("console", (message) => message.type() === "error" && problems.push(message.text()));
  // No backend and no third party: every request goes to the site itself.
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.protocol !== "data:" && url.hostname !== "localhost") problems.push(request.url());
  });
  await page.goto("./");
  await expect(page.locator("#narration")).toContainText("SIGKILL");
});

test.afterEach(() => expect(problems).toEqual([]));

test("a kill between partitions: the replay absorbs what was written and adds the rest", async ({ page }) => {
  await pick(page, "Partition 1 of 3 committed");
  await expect(count(page, "landed")).toHaveText("21,672");
  await expect(count(page, "checkpoint")).toHaveText("4 / 3");

  const narration = page.locator("#narration");
  for (let i = 0; i < 10 && !(await narration.textContent())?.includes("absorbed"); i++) {
    await button(page, "Step").click();
  }
  await expect(narration).toHaveText(
    "Batch 4, partition 0: 1,678 rows offered again, 1,678 absorbed by the primary key, 0 inserted.",
  );
  await expect(count(page, "absorbed")).toHaveText("1,678");
  await expect(count(page, "landed")).toHaveText("21,672");
  await button(page, "Step").click();
  await expect(count(page, "landed")).toHaveText("23,352");

  await button(page, "Go to the end").click();
  await expect(count(page, "landed")).toHaveText("50,000");
  await expect(count(page, "missing")).toHaveText("0");
  await expect(count(page, "absorbed")).toHaveText("1,678");
  await expect(page.locator("#outcome")).toContainText("equal the totals the run itself recorded");
});

test("playing runs to the end, and choosing another run stops it", async ({ page }) => {
  await page.clock.install();
  await button(page, "Play the recovery").click();
  await page.clock.runFor(2_000);
  await expect(button(page, "Pause")).toBeVisible();
  await pick(page, "Sink row written");
  const step = await page.locator(".clock").textContent();
  await page.clock.runFor(2_000);
  await expect(page.locator(".clock")).toHaveText(step ?? "");
  await button(page, "Play the recovery").click();
  await page.clock.runFor(30_000);
  await expect(page.locator("#outcome")).toContainText("Recovered");
  await expect(count(page, "absorbed")).toHaveText("4,998");
});

test("the late event is lost before the fix and written back after it", async ({ page }) => {
  await pick(page, "Before the fix");
  await button(page, "Go to the end").click();
  await expect(count(page, "missing")).toHaveText("1");
  await expect(page.locator("#outcome")).toContainText("the check is green");
  await pick(page, "After the fix");
  await button(page, "Go to the end").click();
  await expect(count(page, "missing")).toHaveText("0");
  await expect(count(page, "landed")).toHaveText("50,001");
});

test("filtering the questions gives the recorded split", async ({ page }) => {
  const shown = page.locator("#shown");
  const questions = page.locator("#questions button");
  await expect(questions).toHaveCount(40);
  await pick(page, "Agreed");
  await expect(questions).toHaveCount(25);
  await expect(shown).toContainText("right on 22 / 25");
  await pick(page, "Differed");
  await expect(questions).toHaveCount(15);
  await expect(shown).toContainText("right on 3 / 15");
  await expect(page.locator("#split")).toContainText("22 / 25");
  await expect(page.locator("#split")).toContainText("3 / 15");
  await expect(page.locator("#outside")).toContainText("89.0%");

  await pick(page, "Agreed");
  await pick(page, "Wrong");
  await expect(questions).toHaveCount(3);
  await questions.first().click();
  await expect(page.locator("#detail")).toContainText("both are wrong");
  await expect(page.locator("#detail")).toContainText("10168");
  await expect(page.locator("#detail")).toContainText("10099");
});

test("a phone shows the page without sideways scrolling", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 800 });
  const width = await page.evaluate(() => document.documentElement.scrollWidth);
  expect(width).toBeLessThanOrEqual(390);
});
