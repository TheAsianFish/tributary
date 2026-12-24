export type Child = Node | string | null;

/** An element with attributes and children. Text is always set as text, never parsed as HTML. */
export function h<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attributes: Record<string, string> = {},
  ...children: Child[]
): HTMLElementTagNameMap[K] {
  const element = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) element.setAttribute(name, value);
  element.append(...children.filter((c) => c !== null));
  return element;
}

export const link = (href: string, text: string): HTMLAnchorElement => h("a", { href }, text);

const REPOSITORY = "https://github.com/TheAsianFish/tributary";
export const repository = (path = ""): string => (path ? `${REPOSITORY}/blob/main/${path}` : REPOSITORY);

/** Where a figure comes from: read from a committed file, or counted by this page. */
export const source = (kind: "recorded" | "counted here", ...detail: Child[]): HTMLElement =>
  h(
    "p",
    { class: "source" },
    h("span", { class: `tag ${kind === "recorded" ? "recorded" : "counted"}` }, kind),
    " ",
    ...detail,
  );

export const number = (value: number): string => value.toLocaleString("en-US");

/** A row of mutually exclusive choices, as native radio buttons. */
export function choices<T extends string>(
  name: string,
  legend: string,
  options: readonly (readonly [T, string])[],
  selected: T,
  onChange: (value: T) => void,
): HTMLFieldSetElement {
  return h(
    "fieldset",
    { class: "choices" },
    h("legend", {}, legend),
    ...options.map(([value, label]) => {
      const input = h("input", { type: "radio", name, value });
      input.checked = value === selected;
      input.addEventListener("change", () => onChange(value));
      return h("label", {}, input, h("span", {}, label));
    }),
  );
}
