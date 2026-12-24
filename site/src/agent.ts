/** The 40 warehouse questions: filters, and the agreement split counted from the rows. */

export type Table = { columns: string[]; rows: (string | null)[][] };

export type Answer = {
  status: "answered" | "failed" | "unanswerable";
  right: boolean;
  attempts: number;
  sql: string | null;
  error: string | null;
  result: Table | null;
};

export type Question = {
  id: string;
  question: string;
  difficulty: string;
  agreed: boolean;
  plain: Answer;
  second: Answer;
  gold: { sql: string; result: Table };
};

export type Split = {
  agreed_right: number;
  agreed_wrong: number;
  differed_right: number;
  differed_wrong: number;
};

type Published = { system: string; questions: number; percent: number; source: string; read: string };

export type AgentData = {
  command: string;
  model: string;
  recorded: { plain: string; second: string };
  warehouse: Split & { p_one_sided: number };
  bird: Split & { p_one_sided: number };
  one_call: { right: number; total: number; low: number; high: number };
  /** gpt-4-turbo in BIRD's first table, and the best row of its table for the 2026 questions. */
  baseline: Published;
  current: Published;
  questions: Question[];
};

export type Filter = { agreement: "all" | "agreed" | "differed"; plain: "all" | "right" | "wrong" };

export const matches = (q: Question, f: Filter): boolean =>
  (f.agreement === "all" || q.agreed === (f.agreement === "agreed")) &&
  (f.plain === "all" || q.plain.right === (f.plain === "right"));

/** The 2 x 2 table; "right" grades the plain pass, the answer a user gets by default. */
export function split(questions: readonly Question[]): Split {
  const count = (agreed: boolean, right: boolean) =>
    questions.filter((q) => q.agreed === agreed && q.plain.right === right).length;
  return {
    agreed_right: count(true, true),
    agreed_wrong: count(true, false),
    differed_right: count(false, true),
    differed_wrong: count(false, false),
  };
}
