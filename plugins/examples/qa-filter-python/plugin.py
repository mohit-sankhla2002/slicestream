#!/usr/bin/env python3
"""Example SliceStream Python plugin (`qa-filter`):
- Rejects configured disallowed modalities or missing PatientID on `instance.before_store`
- Tracks stable study count on `study.stable`
- Exposes `GET /api/plugins/qa-filter/stats`
"""

from __future__ import annotations

import os
import pathlib
import sys

# Locate the bundled Python SDK whether running from a git checkout, an unpacked
# Windows/Linux/macOS release pack, or an explicit SLICESTREAM_SDK_DIR env var.
_HERE = pathlib.Path(__file__).resolve()
for _candidate in (
    pathlib.Path(os.environ["SLICESTREAM_SDK_DIR"]) / "python" if os.environ.get("SLICESTREAM_SDK_DIR") else None,
    _HERE.parents[2] / "sdk" / "python",
    _HERE.parents[3] / "sdk" / "python",
):
    if _candidate is not None and _candidate.is_dir() and str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))
        break

from slicestream_plugin import SliceStreamPlugin

plugin = SliceStreamPlugin(name="qa-filter")
stats = {"accepted": 0, "rejected": 0, "stable_studies": 0}


@plugin.on_before_store
def check_qa(meta: dict) -> dict:
    blocked = {m.upper() for m in plugin.config.get("blocked_modalities", [])}
    require_pid = bool(plugin.config.get("require_patient_id", False))
    modality = (meta.get("modality") or "").upper()
    if modality and modality in blocked:
        stats["rejected"] += 1
        return {
            "decision": "reject",
            "status": 422,
            "reason": f"modality {modality} is blocked by qa-filter",
        }
    if require_pid and not (meta.get("patient_id") or "").strip():
        stats["rejected"] += 1
        return {
            "decision": "reject",
            "status": 422,
            "reason": "missing PatientID (0010,0020)",
        }
    stats["accepted"] += 1
    return {"decision": "accept"}


@plugin.on_study_stable
def on_stable(_ev: dict) -> dict:
    stats["stable_studies"] += 1
    return {"ok": True}


@plugin.route("/stats")
def get_stats(_req: dict) -> tuple[int, dict]:
    return 200, {"plugin": plugin.name, "stats": stats}


if __name__ == "__main__":
    plugin.run()
