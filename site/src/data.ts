import type { AgentData } from "./agent.ts";
import type { CrashData } from "./crash.ts";
import agentJson from "./data/agent.json" with { type: "json" };
import crashJson from "./data/crash.json" with { type: "json" };

// Written by scripts/site_data.py; the tests read the same files through these types.
export const crash = crashJson as unknown as CrashData;
export const agent = agentJson as unknown as AgentData;
