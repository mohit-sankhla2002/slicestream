#!/usr/bin/env node
/**
 * Example SliceStream TypeScript/Node.js plugin (`audit-notifier`):
 * - Records `instance.stored` and `study.deleted` / `series.deleted` / `instance.deleted`
 * - Exposes `GET /api/plugins/audit-notifier/summary`
 */

import { SliceStreamPlugin } from "../../../sdk/typescript/index.mjs";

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
