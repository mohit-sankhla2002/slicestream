#!/usr/bin/env python3
"""Example SliceStream Python plugin (`qa-filter`):
- Rejects configured disallowed modalities or missing PatientID on `instance.before_store`
- Tracks stable study count on `study.stable`
- Exposes `GET /api/plugins/qa-filter/stats`
"""

from __future__ import annotations

import pathlib
import sys

# Allow running directly from the repository checkout without pip install.
SDK_DIR = pathlib.Path(__file__).resolve().parents[3] / "sdk" / "python"
if SDK_DIR.is_dir() and str(SDK_DIR) not in sys.path:
    sys.path.insert(0, str(SDK_DIR))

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
