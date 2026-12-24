import "./style.css";
import { agentPanel } from "./agent-panel.ts";
import { crashPanel } from "./crash-panel.ts";
import { agent, crash } from "./data.ts";
import { h, link, repository } from "./dom.ts";

document.querySelector("#app")?.replaceChildren(
  h(
    "header",
    {},
    h("h1", {}, "Tributary"),
    h(
      "p",
      { class: "lead" },
      "An event pipeline, killed on purpose to see what it loses, and a SQL agent tested for when to doubt it.",
    ),
    h(
      "p",
      {},
      "Kafka, Spark and PostgreSQL do not run in a browser, so nothing here is live. " +
        "This page replays recordings committed to ",
      link(repository(), "the repository"),
      ", and marks each figure as recorded there or counted here.",
    ),
  ),
  crashPanel(crash),
  agentPanel(agent),
  h(
    "footer",
    {},
    link(repository(), "Source"),
    " · ",
    link(repository("RESULTS.md"), "Every number, with its command"),
    " · ",
    link(repository("README.md#architecture"), "Architecture"),
  ),
);
