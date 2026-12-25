import { defineConfig } from "vite";

// Relative URLs, so the same build works at a domain's root and under /<repository>/ on Pages.
export default defineConfig({ base: "./", build: { target: "es2022" } });
