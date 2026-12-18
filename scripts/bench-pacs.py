#!/usr/bin/env python3
"""Load driver for scripts/bench-pacs.sh (python3 standard library only).

Subcommands:

  prepare <src-dir> <dst-dir> [--nonce DIGITS]
      Copy the make_phantom series into <dst-dir>, giving it run-unique
      Study/Series/SOP Instance UIDs so repeated runs against a persistent
      PACS never collide with earlier uploads. UIDs are rewritten in place
      with same-length strings, so no DICOM length field changes. Prints a
      JSON object with the new UIDs.

  run --name NAME --base DICOMWEB_ROOT --files DIR --study UID --series UID
      [--auth user:pass | --token TOKEN] [--batch N] [--iterations N]
      [--warmup N] [--pid PID] [--ws-base http://host:port] [--ws-iterations N]
      [--out FILE]
      STOW-RS ingest, then QIDO-RS / WADO-RS latency loops, optional
      SliceStream WebSocket stream timing (node + scripts/slowlink-client.mjs)
      and /proc RSS sampling. Writes one JSON result. Exit status 1 when any
      request failed (the JSON still lists what succeeded).

  report FILE...
      Print a Markdown comparison table of result JSON files.

Every request goes through http.client, which never consults HTTP_PROXY /
http_proxy, so loopback targets are reached directly even when a proxy is
configured in the environment.
"""

import argparse
import base64
import glob
import http.client
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time
import urllib.parse
import uuid

# Fixed UID prefix written by crates/slicestream-core/examples/make_phantom.rs
# (study ...0002, series ...0001, SOP ...1zzzzz all start with it).
PHANTOM_PREFIX = b"2.25.1000000000000"
NONCE_DIGITS = len(PHANTOM_PREFIX) - len(b"2.25.1")
CHUNK = 256 * 1024
FRAME_ACCEPT = 'multipart/related; type="application/octet-stream"; transfer-syntax=*'
JSON_ACCEPT = "application/dicom+json"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


# ---------------------------------------------------------------- prepare


def rewrite_uid(uid, nonce):
    """Same-length replacement of the phantom prefix in one UID string."""
    assert uid.startswith(PHANTOM_PREFIX.decode())
    return "2.25.1" + nonce + uid[len(PHANTOM_PREFIX):]


def cmd_prepare(args):
    nonce = args.nonce or str(time.time_ns() // 1_000_000 % 10**NONCE_DIGITS)
    nonce = nonce.zfill(NONCE_DIGITS)[-NONCE_DIGITS:]
    if not nonce.isdigit():
        sys.exit("error: --nonce must be digits")
    new_prefix = b"2.25.1" + nonce.encode()
    os.makedirs(args.dst, exist_ok=True)
    files = sorted(glob.glob(os.path.join(args.src, "*.dcm")))
    if not files:
        sys.exit(f"error: no .dcm files in {args.src}")
    total = 0
    for path in files:
        # One phantom instance is ~0.5 MiB at 512x512; rewriting it in
        # memory is bounded by the instance size, not the series size.
        with open(path, "rb") as f:
            data = f.read()
        # Study, Series, SOP Instance UID and MediaStorageSOPInstanceUID.
        if data.count(PHANTOM_PREFIX) < 4:
            sys.exit(f"error: {path} does not look like a make_phantom file")
        data = data.replace(PHANTOM_PREFIX, new_prefix)
        with open(os.path.join(args.dst, os.path.basename(path)), "wb") as f:
            f.write(data)
        total += len(data)
    study = rewrite_uid("2.25.1000000000000000000000000000002", nonce)
    series = rewrite_uid("2.25.1000000000000000000000000000001", nonce)
    sops = [
        rewrite_uid(f"2.25.1000000000000000000000000001{z:05}", nonce)
        for z in range(len(files))
    ]
    print(json.dumps({"study": study, "series": series, "instances": len(files),
                      "bytes": total, "first_sop": sops[0], "nonce": nonce}))


# ---------------------------------------------------------------- HTTP


class HttpError(Exception):
    pass


# Anything a failed request can raise.
REQ_ERRORS = (HttpError, OSError, http.client.HTTPException, ValueError)


class Client:
    """One keep-alive connection to a DICOMweb root."""

    def __init__(self, base, auth=None, token=None, timeout=120):
        u = urllib.parse.urlsplit(base.rstrip("/"))
        if u.scheme not in ("http", "https"):
            raise SystemExit(f"error: unsupported URL scheme in {base}")
        self.scheme, self.host, self.port = u.scheme, u.hostname, u.port
        self.prefix = u.path
        self.timeout = timeout
        self.headers = {}
        if auth:
            self.headers["Authorization"] = "Basic " + base64.b64encode(auth.encode()).decode()
        elif token:
            self.headers["Authorization"] = "Bearer " + token
        self.conn = None

    def _connect(self):
        cls = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
        self.conn = cls(self.host, self.port, timeout=self.timeout)

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None

    def get(self, path, accept):
        """GET; returns (status, body bytes count, seconds incl. full body)."""
        headers = dict(self.headers, Accept=accept)
        for attempt in (0, 1):
            if self.conn is None:
                self._connect()
            t0 = time.perf_counter()
            try:
                self.conn.request("GET", self.prefix + path, headers=headers)
                resp = self.conn.getresponse()
                n = 0
                while True:
                    chunk = resp.read(CHUNK)
                    if not chunk:
                        break
                    n += len(chunk)
                dt = time.perf_counter() - t0
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                # A keep-alive connection the server closed: retry once fresh.
                self.close()
                if attempt:
                    raise
                continue
            except Exception:
                self.close()
                raise
            if resp.getheader("Connection", "").lower() == "close":
                self.close()
            if not 200 <= resp.status < 300:
                raise HttpError(f"GET {path} -> HTTP {resp.status}")
            return resp.status, n, dt
        raise HttpError(f"GET {path} failed")

    def get_json(self, path):
        if self.conn is None:
            self._connect()
        try:
            self.conn.request("GET", self.prefix + path,
                              headers=dict(self.headers, Accept=JSON_ACCEPT))
            resp = self.conn.getresponse()
            body = resp.read()
        except Exception:
            self.close()
            raise
        if resp.status == 204:
            return []
        if not 200 <= resp.status < 300:
            raise HttpError(f"GET {path} -> HTTP {resp.status}")
        return json.loads(body) if body else []

    def stow(self, paths):
        """POST one multipart/related batch, streaming files from disk."""
        boundary = "slicestream-bench-" + uuid.uuid4().hex
        heads = [f"--{boundary}\r\nContent-Type: application/dicom\r\n\r\n".encode() for _ in paths]
        tail = f"--{boundary}--\r\n".encode()
        sizes = [os.path.getsize(p) for p in paths]
        length = sum(len(h) + s + 2 for h, s in zip(heads, sizes)) + len(tail)
        self.close()  # a fresh connection per batch keeps batches independent
        self._connect()
        c = self.conn
        t0 = time.perf_counter()
        c.putrequest("POST", self.prefix + "/studies", skip_accept_encoding=True)
        for k, v in self.headers.items():
            c.putheader(k, v)
        c.putheader("Content-Type", f'multipart/related; type="application/dicom"; boundary={boundary}')
        c.putheader("Accept", JSON_ACCEPT)
        c.putheader("Content-Length", str(length))
        c.endheaders()
        for head, path in zip(heads, paths):
            c.send(head)
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(CHUNK)
                    if not chunk:
                        break
                    c.send(chunk)
            c.send(b"\r\n")
        c.send(tail)
        resp = c.getresponse()
        body = resp.read()
        dt = time.perf_counter() - t0
        self.close()
        if resp.status != 200:
            snippet = body[:300].decode("utf-8", "replace")
            raise HttpError(f"STOW-RS -> HTTP {resp.status}: {snippet}")
        return dt, length


# ---------------------------------------------------------------- stats


def pct(sorted_vals, p):
    """Nearest-rank percentile of an ascending list."""
    if not sorted_vals:
        return None
    k = max(1, -(-len(sorted_vals) * p // 100))  # ceil
    return sorted_vals[int(k) - 1]


def summarize_ms(seconds):
    v = sorted(s * 1000 for s in seconds)
    if not v:
        return None
    r = lambda x: round(x, 3)
    return {"n": len(v), "p50": r(pct(v, 50)), "p95": r(pct(v, 95)), "p99": r(pct(v, 99)),
            "mean": r(statistics.fmean(v)), "min": r(v[0]), "max": r(v[-1])}


def rss_kib(pid):
    if not pid:
        return None
    try:
        with open(f"/proc/{pid}/status") as f:
            fields = dict(line.split(":", 1) for line in f if ":" in line)
        return {k: int(fields[k].split()[0]) for k in ("VmRSS", "VmHWM") if k in fields}
    except OSError:
        return None


def machine_info():
    info = {"nproc": os.cpu_count(), "kernel": platform.release(), "python": platform.python_version()}
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    info["cpu"] = line.split(":", 1)[1].strip()
                    break
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal"):
                    info["mem_gib"] = round(int(line.split()[1]) / 1024 / 1024, 1)
                    break
    except OSError:
        pass
    return info


# ---------------------------------------------------------------- run


def cmd_run(args):
    files = sorted(glob.glob(os.path.join(args.files, "*.dcm")))
    if not files:
        sys.exit(f"error: no .dcm files in {args.files}")
    client = Client(args.base, args.auth, args.token)
    study, series = args.study, args.series
    result = {
        "target": args.name, "base": args.base, "machine": machine_info(),
        "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "dataset": {"instances": len(files), "bytes": sum(os.path.getsize(p) for p in files),
                    "study": study, "series": series},
        "iterations": args.iterations, "warmup": args.warmup, "errors": [],
    }
    log = lambda msg: print(f"   [{args.name}] {msg}", file=sys.stderr, flush=True)
    rss = {"before": rss_kib(args.pid)}

    # 1. STOW-RS ingest.
    try:
        batch_times, sent = [], 0
        t0 = time.perf_counter()
        for i in range(0, len(files), args.batch):
            dt, n = client.stow(files[i:i + args.batch])
            batch_times.append(dt)
            sent += n
        wall = time.perf_counter() - t0
        result["stow"] = {
            "batch_size": args.batch, "batches": len(batch_times), "seconds": round(wall, 4),
            "request_bytes": sent,
            "instances_per_s": round(len(files) / wall, 2),
            "mib_per_s": round(sent / wall / 1048576, 2),
            "batch_ms": summarize_ms(batch_times),
        }
        log(f"STOW-RS {len(files)} instances in {wall:.3f} s")
    except REQ_ERRORS as e:
        client.close()
        result["errors"].append(f"stow: {e}")
        log(f"STOW-RS failed: {e}")
    rss["after_stow"] = rss_kib(args.pid)

    # Some archives index asynchronously; wait until QIDO sees everything.
    inst_path = f"/studies/{study}/series/{series}/instances"
    stow_ok = "stow" in result
    deadline = time.time() + (args.index_timeout if stow_ok else 0)
    seen = -1
    while True:
        try:
            seen = len(client.get_json(inst_path))
        except REQ_ERRORS as e:
            seen = -1
        if seen >= len(files) or time.time() > deadline:
            break
        time.sleep(0.25)
    if seen < len(files):
        result["errors"].append(f"index: QIDO-RS saw {seen} of {len(files)} instances")
        log(f"QIDO-RS sees {seen} of {len(files)} instances; continuing")
    client.close()

    sops = [None] * len(files)
    try:
        listing = client.get_json(inst_path)
        sops = sorted(i["00080018"]["Value"][0] for i in listing)
    except REQ_ERRORS + (KeyError, IndexError, TypeError) as e:
        result["errors"].append(f"instance list: {e}")
    client.close()

    first_sop = sops[0] if sops and sops[0] else None
    loops = [
        ("qido_studies", lambda i: (f"/studies?StudyInstanceUID={study}", JSON_ACCEPT)),
        ("qido_series", lambda i: (f"/studies/{study}/series", JSON_ACCEPT)),
        ("qido_instances", lambda i: (inst_path, JSON_ACCEPT)),
        ("wado_metadata", lambda i: (f"/studies/{study}/series/{series}/metadata", JSON_ACCEPT)),
    ]
    if first_sop:
        loops += [
            ("wado_frame", lambda i: (
                f"/studies/{study}/series/{series}/instances/{sops[i % len(sops)]}/frames/1",
                FRAME_ACCEPT)),
            ("wado_rendered", lambda i: (
                f"/studies/{study}/series/{series}/instances/{sops[i % len(sops)]}/frames/1/rendered",
                "image/jpeg")),
        ]
    for name, req in loops:
        times, sizes = [], set()
        try:
            for i in range(args.warmup):
                client.get(*req(i))
            for i in range(args.iterations):
                _, n, dt = client.get(*req(i))
                times.append(dt)
                sizes.add(n)
            result[name] = dict(summarize_ms(times), response_bytes=sorted(sizes))
            log(f"{name}: p50 {result[name]['p50']} ms")
        except REQ_ERRORS as e:
            result["errors"].append(f"{name}: {e}")
            log(f"{name} failed: {e}")
        client.close()

    # SliceStream only: WebSocket plain stream via the slow-link client.
    if args.ws_base:
        result["ws_plain"] = ws_bench(args, result, log)

    rss["after"] = rss_kib(args.pid)
    result["rss_kib"] = rss if args.pid else None
    result["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")

    out = json.dumps(result, indent=2)
    if args.out:
        with open(args.out, "w") as f:
            f.write(out + "\n")
    else:
        print(out)
    if result["errors"]:
        for e in result["errors"]:
            print(f"error: [{args.name}] {e}", file=sys.stderr)
        return 1
    return 0


def ws_bench(args, result, log):
    node = shutil.which("node")
    if not node:
        log("node not found; skipping the WebSocket stream")
        return {"skipped": "node not found"}
    api = Client(args.ws_base)
    try:
        api._connect()
        api.conn.request("GET", "/api/series", headers={"Accept": "application/json"})
        resp = api.conn.getresponse()
        listing = json.loads(resp.read())
        if resp.status != 200:
            raise HttpError(f"GET /api/series -> HTTP {resp.status}")
    except REQ_ERRORS as e:
        result["errors"].append(f"ws_plain: {e}")
        return None
    finally:
        api.close()
    uid = next((s.get("uid") for s in listing if s.get("uid") == args.series), None)
    if uid is None:
        result["errors"].append(f"ws_plain: series {args.series} not in /api/series")
        return None
    ws_url = args.ws_base.replace("http://", "ws://", 1).replace("https://", "wss://", 1)
    ws_url = f"{ws_url.rstrip('/')}/api/series/{uid}/stream"
    client_js = os.path.join(SCRIPT_DIR, "slowlink-client.mjs")
    first, full = [], []
    runs = args.ws_iterations
    for i in range(1 + runs):  # the first run is warmup
        try:
            out = subprocess.run([node, client_js, ws_url, "--timeout-ms", "120000"],
                                 capture_output=True, text=True, timeout=150)
        except subprocess.TimeoutExpired:
            result["errors"].append("ws_plain: client timed out")
            return None
        if out.returncode != 0:
            result["errors"].append(f"ws_plain: client failed: {out.stderr.strip()[-300:]}")
            return None
        r = json.loads(out.stdout.strip().splitlines()[-1])
        if i:
            first.append(r["firstImageMs"] / 1000)
            full.append(r["allLosslessMs"] / 1000)
    res = {"url_path": f"/api/series/{uid}/stream",
           "time_to_first_frame_ms": summarize_ms(first),
           "full_series_ms": summarize_ms(full),
           "note": "includes node process WebSocket connect; loopback, no throttling"}
    log(f"ws plain: TTFF p50 {res['time_to_first_frame_ms']['p50']} ms, "
        f"full p50 {res['full_series_ms']['p50']} ms")
    return res


# ---------------------------------------------------------------- report


def cmd_report(args):
    results = []
    for p in args.files:
        with open(p) as f:
            results.append(json.load(f))
    if not results:
        sys.exit("error: no results")
    names = [r["target"] for r in results]
    print("| Metric | " + " | ".join(names) + " |")
    print("|---|" + "---|" * len(names))

    def row(label, fn):
        cells = []
        for r in results:
            try:
                v = fn(r)
            except (KeyError, TypeError):
                v = None
            cells.append("n/a" if v is None else str(v))
        print(f"| {label} | " + " | ".join(cells) + " |")

    row("Instances (bytes)", lambda r: f"{r['dataset']['instances']} ({r['dataset']['bytes']})")
    row("STOW-RS batch size", lambda r: r["stow"]["batch_size"])
    row("STOW-RS wall time (s)", lambda r: r["stow"]["seconds"])
    row("STOW-RS instances/s", lambda r: r["stow"]["instances_per_s"])
    row("STOW-RS MiB/s", lambda r: r["stow"]["mib_per_s"])
    lat = lambda key: (lambda r: "{p50} / {p95} / {p99}".format(**r[key]))
    for key, label in [("qido_studies", "QIDO-RS studies"), ("qido_series", "QIDO-RS series"),
                       ("qido_instances", "QIDO-RS instances"),
                       ("wado_metadata", "WADO-RS series metadata"),
                       ("wado_frame", "WADO-RS frame (octet-stream, ts=*)"),
                       ("wado_rendered", "WADO-RS frame /rendered (JPEG)")]:
        row(f"{label} p50/p95/p99 ms", lat(key))
    row("WS plain TTFF p50/p95/p99 ms", lambda r: "{p50} / {p95} / {p99}".format(
        **r["ws_plain"]["time_to_first_frame_ms"]))
    row("WS plain full series p50/p95/p99 ms", lambda r: "{p50} / {p95} / {p99}".format(
        **r["ws_plain"]["full_series_ms"]))
    mib = lambda k: round(k / 1024, 1)
    row("RSS before (MiB)", lambda r: mib(r["rss_kib"]["before"]["VmRSS"]))
    row("RSS after STOW (MiB)", lambda r: mib(r["rss_kib"]["after_stow"]["VmRSS"]))
    row("RSS after all (MiB)", lambda r: mib(r["rss_kib"]["after"]["VmRSS"]))
    row("Peak RSS VmHWM (MiB)", lambda r: mib(r["rss_kib"]["after"]["VmHWM"]))
    row("Errors", lambda r: len(r["errors"]))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    pp = sub.add_parser("prepare")
    pp.add_argument("src")
    pp.add_argument("dst")
    pp.add_argument("--nonce")

    pr = sub.add_parser("run")
    pr.add_argument("--name", required=True)
    pr.add_argument("--base", required=True, help="DICOMweb root URL")
    pr.add_argument("--files", required=True)
    pr.add_argument("--study", required=True)
    pr.add_argument("--series", required=True)
    pr.add_argument("--auth", help="user:pass for HTTP Basic")
    pr.add_argument("--token", help="Bearer token")
    pr.add_argument("--batch", type=int, default=16)
    pr.add_argument("--iterations", type=int, default=20)
    pr.add_argument("--warmup", type=int, default=2)
    pr.add_argument("--pid", type=int)
    pr.add_argument("--ws-base", help="SliceStream HTTP base for /api/series/{uid}/stream")
    pr.add_argument("--ws-iterations", type=int, default=5)
    pr.add_argument("--index-timeout", type=float, default=60)
    pr.add_argument("--out")

    rp = sub.add_parser("report")
    rp.add_argument("files", nargs="+")

    args = p.parse_args()
    if args.cmd == "prepare":
        cmd_prepare(args)
    elif args.cmd == "run":
        if args.batch < 1 or args.iterations < 1 or args.warmup < 0:
            sys.exit("error: --batch and --iterations must be >= 1, --warmup >= 0")
        sys.exit(cmd_run(args))
    else:
        cmd_report(args)


if __name__ == "__main__":
    main()
