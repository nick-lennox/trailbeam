/*
  Builds the shell (./shell) into the server package (server/), where Trailbeam serves it:
  /message is shell/index.html, and its files are under /ui/. The output is not committed: the
  container build and releases run `npm run build`; without it, Trailbeam serves its HTML timeline.

  It also writes THIRD_PARTY_NOTICES.txt there, the licences of the packages it bundles
  (scripts/third-party-notices.mjs); npm run notices updates the checked-in copy.

  npm run dev serves the shell on :5173 and sends /api and /favicon.ico to a Trailbeam on :4318.
*/
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import thirdPartyNotices from "./scripts/third-party-notices.mjs";

export default defineConfig({
  root: "shell",
  base: "/ui/",
  plugins: [react(), tailwindcss(), thirdPartyNotices()],
  build: { outDir: "../../server/src/trailbeam/server/ui", emptyOutDir: true },
  server: { proxy: { "/api": "http://127.0.0.1:4318", "/favicon.ico": "http://127.0.0.1:4318" } },
});
