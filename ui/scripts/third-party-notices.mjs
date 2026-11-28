/*
  THIRD_PARTY_NOTICES.txt for the built shell (QV-645, LICENSING.md "Third-party notices").

  The build bundles React, lucide-react, three OFL fonts and a little of Tailwind's and Vite's own code. Their
  licences (MIT, ISC, OFL-1.1) ask for their copyright and licence notices to go with every copy, and the minifier
  drops the comments that held them. This Vite plugin writes those notices next to the build's index.html, so they
  ship in the wheel and the container images and the server serves them at /ui/THIRD_PARTY_NOTICES.txt.

  The packages are the ones the build actually used: every node_modules package a bundled module or an emitted
  asset (the font files) comes from, plus ALWAYS below. The text is ui/THIRD_PARTY_NOTICES.txt, checked in: the
  build fails when that file isn't what this plugin would write now (a dependency was added, removed or upgraded),
  and `npm run notices` rewrites it. scripts/licences.py checks the file's versions against package-lock.json.
*/
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const UI = join(dirname(fileURLToPath(import.meta.url)), "..");
export const NOTICES = join(UI, "THIRD_PARTY_NOTICES.txt");

// Code in the bundle that no module id names: Tailwind writes its preflight reset and utilities into the CSS from
// @import "tailwindcss", through its own plugin.
const ALWAYS = ["tailwindcss"];
// Vite's own helpers come in as virtual modules (\0vite/modulepreload-polyfill.js and the like).
const VIRTUAL = [[/^\0vite\//, "vite"]];
// Where a package's LICENSE holds more than its own licence: Vite's lists the dependencies bundled into Vite itself,
// which the shell doesn't ship.
const LICENCE_ENDS = { vite: /^# Licenses of bundled dependencies/m };
const LICENCE_FILES = ["LICENSE", "LICENSE.md", "LICENSE.txt", "LICENCE", "OFL.txt"];

/** The package a path under node_modules belongs to ("react", "@fontsource/newsreader"), or null. */
export function packageOf(path) {
  const i = path.replace(/\\/g, "/").lastIndexOf("node_modules/");
  if (i < 0) return null;
  const parts = path.replace(/\\/g, "/").slice(i + "node_modules/".length).split("/");
  return parts[0].startsWith("@") ? `${parts[0]}/${parts[1]}` : parts[0];
}

function licenceText(dir, name) {
  const file = LICENCE_FILES.map((f) => join(dir, f)).find((f) => existsSync(f));
  if (!file) throw new Error(`third-party notices: ${name} has no LICENSE file in ${dir}`);
  let text = readFileSync(file, "utf8").replace(/\r\n/g, "\n");
  const end = LICENCE_ENDS[name]?.exec(text);
  if (end) text = text.slice(0, end.index);
  return text.trim();
}

function sourceOf(pkg) {
  const repo = typeof pkg.repository === "string" ? pkg.repository : pkg.repository?.url;
  return (repo || pkg.homepage || "").replace(/^git\+/, "").replace(/\.git$/, "") || `https://www.npmjs.com/package/${pkg.name}`;
}

/** The text of THIRD_PARTY_NOTICES.txt for these package names, read from node_modules. */
export function render(names) {
  const pkgs = [...new Set(names)].sort().map((name) => {
    const dir = join(UI, "node_modules", name);
    const pkg = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    return { name, version: pkg.version, licence: pkg.license, source: sourceOf(pkg), text: licenceText(dir, name) };
  });
  const w = Math.max(...pkgs.map((p) => p.name.length), "Package".length) + 2;
  const v = Math.max(...pkgs.map((p) => p.version.length), "Version".length) + 2;
  const rule = "-".repeat(78);
  return [
    "Third-party software in Trailbeam's web UI",
    "",
    "The web UI that the Trailbeam server serves (built from ui/ in https://github.com/nick-lennox/trailbeam)",
    "includes the packages below. Trailbeam's own code is under AGPL-3.0-only (LICENSING.md); each package",
    "below is under its own licence, whose text follows the list. This file is written by ui/scripts/",
    "third-party-notices.mjs: run `npm run notices` in ui/ to update it.",
    "",
    "Package".padEnd(w) + "Version".padEnd(v) + "Licence",
    ...pkgs.map((p) => p.name.padEnd(w) + p.version.padEnd(v) + p.licence),
    ...pkgs.flatMap((p) => ["", rule, `${p.name} ${p.version} (${p.licence})`, p.source, rule, "", p.text]),
    "",
  ].join("\n");
}

/** The Vite plugin. In `vite build --mode notices` (npm run notices) it rewrites the checked-in file. */
export default function thirdPartyNotices() {
  let write = false;
  return {
    name: "trailbeam-third-party-notices",
    apply: "build",
    configResolved(config) {
      write = config.mode === "notices";
    },
    generateBundle(_options, bundle) {
      const names = new Set(ALWAYS);
      for (const out of Object.values(bundle)) {
        for (const id of out.moduleIds ?? []) {
          const name = packageOf(id) ?? VIRTUAL.find(([re]) => re.test(id))?.[1];
          if (name) names.add(name);
        }
        for (const f of out.originalFileNames ?? []) {
          const name = packageOf(f);
          if (name) names.add(name);
        }
      }
      const text = render(names);
      if (write) {
        writeFileSync(NOTICES, text);
      } else if (!existsSync(NOTICES) || readFileSync(NOTICES, "utf8") !== text) {
        this.error("ui/THIRD_PARTY_NOTICES.txt doesn't match the packages this build bundles (one was added, removed "
          + "or upgraded): run `npm run notices` in ui/ and commit the file");
      }
      this.emitFile({ type: "asset", fileName: "THIRD_PARTY_NOTICES.txt", source: text });
    },
  };
}
