#!/usr/bin/env node
/**
 * Example SliceStream TypeScript/Node.js plugin (`audit-notifier`):
 * - Records `instance.stored` and `study.deleted` / `series.deleted` / `instance.deleted`
 * - Exposes `GET /api/plugins/audit-notifier/summary`
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const sdkCandidates = [
  process.env.SLICESTREAM_SDK_DIR
    ? path.join(process.env.SLICESTREAM_SDK_DIR, "typescript", "index.mjs")
    : null,
  path.resolve(here, "../../sdk/typescript/index.mjs"),
  path.resolve(here, "../../../sdk/typescript/index.mjs"),
].filter(Boolean);
const sdkPath = sdkCandidates.find((p) => fs.existsSync(p));
if (!sdkPath) {
  throw new Error(`SliceStream TypeScript SDK not found in: ${sdkCandidates.join(", ")}`);
}
const { SliceStreamPlugin } = await import(pathToFileURL(sdkPath).href);

const stats = {
  stored: 0,
  deleted: 0,
  recent: [],
};

const plugin = new SliceStreamPlugin({ name: "audit-notifier" })
  .onInstanceStored((ev) => {
    stats.stored += 1;
    stats.recent.push({ kind: "stored", sop: ev.sop_instance_uid });
    if (stats.recent.length > 50) stats.recent.shift();
  })
  .onDeleted((ev) => {
    stats.deleted += 1;
    stats.recent.push({ kind: "deleted", scope: ev.scope, study: ev.study_uid });
    if (stats.recent.length > 50) stats.recent.shift();
  })
  .route("GET", "/summary", () => ({
    status: 200,
    body: { plugin: plugin.name, ...stats },
  }));

await plugin.listen();
