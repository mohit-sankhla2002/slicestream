#!/usr/bin/env bash
# PACS benchmark: SliceStream against Orthanc and dcm4chee over DICOMweb,
# with one identical generated dataset per target (see docs/BENCHMARKS.md).
#
#   scripts/bench-pacs.sh [--smoke] [--targets slicestream,orthanc,dcm4chee]
#                         [--instances N] [--iterations N] [--warmup N]
#                         [--batch N] [--ws-iterations N] [--out DIR] [--docker]
#                         [--no-build]
#
# Targets:
#   slicestream  built here (cargo build --release --offline) and started on a
#                free loopback port with a temporary storage root.
#   orthanc      ORTHANC_URL, the DICOMweb root (http://localhost:8042/dicom-web);
#                ORTHANC_AUTH=user:pass for HTTP Basic, ORTHANC_TOKEN for Bearer.
#   dcm4chee     DCM4CHEE_URL (http://localhost:8080/dcm4chee-arc/aets/DCM4CHEE/rs);
#                DCM4CHEE_AUTH / DCM4CHEE_TOKEN likewise.
# External targets without a URL are skipped with a message.
#
# Measures STOW-RS ingest throughput, QIDO-RS / WADO-RS latency p50/p95/p99
# and, for SliceStream only, plain WebSocket stream time-to-first-frame and
# full-series time plus server RSS from /proc. Writes <target>.json to --out
# (default target/bench-pacs/<timestamp>) and a Markdown table to stdout.
#
# --smoke: 4 instances, 3 iterations, slicestream only (under 2 minutes once
# built). Any HTTP error makes the script exit non-zero, in every mode.
# --docker: print the docker commands that launch Orthanc and dcm4chee
# locally, and exit. --no-build: use the binaries already in target/release.
# Needs: cargo, python3 (stdlib only), curl; node 22+
# for the WebSocket measurements (skipped without it).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRIVER="$ROOT_DIR/scripts/bench-pacs.py"
SERVER="$ROOT_DIR/target/release/slicestream-server"
PHANTOM="$ROOT_DIR/target/release/examples/make_phantom"

# Loopback must never go through an HTTP proxy from the environment.
export NO_PROXY="127.0.0.1,localhost,::1${NO_PROXY:+,$NO_PROXY}"
export no_proxy="$NO_PROXY"

SMOKE=""
TARGETS="slicestream"
INSTANCES=64
ITERATIONS=20
WARMUP=2
BATCH=16
WS_ITERATIONS=5
OUT=""
DOCKER=""
BUILD=1
SIZE=512

usage() { sed -n '2,29p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }
need_int() { [[ "$2" =~ ^[1-9][0-9]*$ ]] || { echo "error: $1 needs a positive integer, got '$2'" >&2; exit 2; }; }

while [ $# -gt 0 ]; do
  case "$1" in
    --smoke) SMOKE=1 ;;
    --targets) TARGETS="${2:?--targets needs a value}"; shift ;;
    --instances) need_int "$1" "${2:-}"; INSTANCES="$2"; shift ;;
    --iterations) need_int "$1" "${2:-}"; ITERATIONS="$2"; shift ;;
    --warmup) [[ "${2:-}" =~ ^[0-9]+$ ]] || { echo "error: --warmup needs an integer" >&2; exit 2; }; WARMUP="$2"; shift ;;
    --batch) need_int "$1" "${2:-}"; BATCH="$2"; shift ;;
    --ws-iterations) need_int "$1" "${2:-}"; WS_ITERATIONS="$2"; shift ;;
    --out) OUT="${2:?--out needs a directory}"; shift ;;
    --docker) DOCKER=1 ;;
    --no-build) BUILD="" ;;
    -h|--help) usage 0 ;;
    *) echo "error: unknown argument $1" >&2; usage ;;
  esac
  shift
done

if [ -n "$DOCKER" ]; then
  ORTHANC_IMAGE="${ORTHANC_IMAGE:-orthancteam/orthanc:latest}"
  DCM4CHEE_VERSION="${DCM4CHEE_VERSION:-5.34.1}"
  cat <<EOF
# Orthanc (orthancteam/orthanc, DICOMweb plugin on, no auth, loopback only):
docker run -d --rm --name bench-orthanc -p 127.0.0.1:8042:8042 \\
  -e ORTHANC__AUTHENTICATION_ENABLED=false -e DICOM_WEB_PLUGIN_ENABLED=true \\
  $ORTHANC_IMAGE
export ORTHANC_URL=http://127.0.0.1:8042/dicom-web

# dcm4chee-arc-light minimal stack (LDAP + PostgreSQL + archive). Check
# https://github.com/dcm4che/dcm4chee-arc-light/wiki/Running-on-Docker for
# the slapd/postgres tags that match dcm4chee-arc-psql:$DCM4CHEE_VERSION.
docker network create bench-dcm4chee
docker run -d --rm --network=bench-dcm4chee --name ldap \\
  dcm4che/slapd-dcm4chee:\${SLAPD_TAG:-2.6.8-34.1}
docker run -d --rm --network=bench-dcm4chee --name db \\
  -e POSTGRES_DB=pacsdb -e POSTGRES_USER=pacs -e POSTGRES_PASSWORD=pacs \\
  dcm4che/postgres-dcm4chee:\${POSTGRES_TAG:-17.4-34}
docker run -d --rm --network=bench-dcm4chee --name arc -p 127.0.0.1:8080:8080 \\
  -e POSTGRES_DB=pacsdb -e POSTGRES_USER=pacs -e POSTGRES_PASSWORD=pacs \\
  -e WILDFLY_CHOWN=/storage -e WILDFLY_WAIT_FOR="ldap:389 db:5432" \\
  dcm4che/dcm4chee-arc-psql:$DCM4CHEE_VERSION
# wait until the archive answers (first start takes a minute or two):
until curl -sf --noproxy '*' http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs/studies?limit=1 >/dev/null; do sleep 5; done
export DCM4CHEE_URL=http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs

# then:
scripts/bench-pacs.sh --targets slicestream,orthanc,dcm4chee --instances 64 --iterations 20
# cleanup:
docker stop bench-orthanc arc db ldap; docker network rm bench-dcm4chee
EOF
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    for img in "$ORTHANC_IMAGE" "dcm4che/dcm4chee-arc-psql:$DCM4CHEE_VERSION"; do
      if docker image inspect "$img" >/dev/null 2>&1; then echo "# image present locally: $img"
      else echo "# image not present locally (docker pull needed): $img"; fi
    done
  else
    echo "# note: docker is not usable here (not installed or daemon unreachable); commands were not run"
  fi
  exit 0
fi

if [ -n "$SMOKE" ]; then
  TARGETS="slicestream"; INSTANCES=4; ITERATIONS=3; WARMUP=1; BATCH=4; WS_ITERATIONS=2
fi

for tool in cargo python3 curl; do
  command -v "$tool" >/dev/null 2>&1 || { echo "error: required tool '$tool' not found" >&2; exit 2; }
done
[ -r /proc/self/status ] || { echo "error: needs Linux /proc" >&2; exit 2; }

IFS=',' read -r -a TARGET_LIST <<<"$TARGETS"
for t in "${TARGET_LIST[@]}"; do
  case "$t" in slicestream|orthanc|dcm4chee) ;; *) echo "error: unknown target '$t'" >&2; exit 2 ;; esac
done

OUT="${OUT:-$ROOT_DIR/target/bench-pacs/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"

cd "$ROOT_DIR"
if [ -n "$BUILD" ]; then
  echo "== build (release, offline)" >&2
  if [[ ",$TARGETS," == *",slicestream,"* ]]; then
    cargo build -q --release --offline -p slicestream-server
  fi
  cargo build -q --release --offline -p slicestream-core --example make_phantom
fi
for bin in "$PHANTOM" $([[ ",$TARGETS," == *",slicestream,"* ]] && echo "$SERVER"); do
  [ -x "$bin" ] || { echo "error: $bin is missing (run without --no-build)" >&2; exit 2; }
done

TMP="$(mktemp -d)"
SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; fi
  rm -rf "$TMP"
}
trap cleanup EXIT

echo "== dataset: $INSTANCES CT-like ${SIZE}x${SIZE} 16-bit instances (make_phantom)" >&2
"$PHANTOM" "$TMP/phantom-src" "$INSTANCES" "$SIZE" >/dev/null
# One dataset for every target; run-unique UIDs avoid clashing with data a
# persistent PACS kept from an earlier run.
DATASET_JSON="$(python3 "$DRIVER" prepare "$TMP/phantom-src" "$TMP/dataset")"
rm -rf "$TMP/phantom-src"
read -r STUDY SERIES < <(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["study"], d["series"])' "$DATASET_JSON")
echo "   study $STUDY, series $SERIES" >&2

free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }

start_slicestream() {
  local port; port="$(free_port)"
  BASE="http://127.0.0.1:$port"
  cat >"$TMP/slicestream.toml" <<CFG
[storage]
root = "$TMP/storage"

[http]
addr = "127.0.0.1:$port"

[dimse]
enabled = false
CFG
  NO_COLOR=1 "$SERVER" --config "$TMP/slicestream.toml" serve >"$TMP/server.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    if curl -sf --noproxy '*' "$BASE/api/series" >/dev/null 2>&1; then return 0; fi
    kill -0 "$SERVER_PID" 2>/dev/null || { echo "error: slicestream exited" >&2; tail -n 30 "$TMP/server.log" >&2; exit 1; }
    sleep 0.1
  done
  echo "error: slicestream did not answer within 10 s" >&2
  tail -n 30 "$TMP/server.log" >&2
  exit 1
}

COMMON=(--files "$TMP/dataset" --study "$STUDY" --series "$SERIES"
  --batch "$BATCH" --iterations "$ITERATIONS" --warmup "$WARMUP")
FAILED=0
RESULTS=()
for t in "${TARGET_LIST[@]}"; do
  case "$t" in
    slicestream)
      start_slicestream
      echo "== slicestream at $BASE (pid $SERVER_PID)" >&2
      ws=()
      if command -v node >/dev/null 2>&1; then ws=(--ws-base "$BASE" --ws-iterations "$WS_ITERATIONS")
      else echo "   node not found: skipping WebSocket measurements" >&2; fi
      python3 "$DRIVER" run --name slicestream --base "$BASE/dicom-web" --pid "$SERVER_PID" \
        "${ws[@]}" "${COMMON[@]}" --out "$OUT/slicestream.json" || FAILED=1
      kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; SERVER_PID=""
      if [ "$FAILED" -ne 0 ]; then echo "--- last lines of server.log:" >&2; tail -n 20 "$TMP/server.log" >&2; fi
      ;;
    orthanc|dcm4chee)
      up="$(echo "$t" | tr '[:lower:]' '[:upper:]')"
      url_var="${up}_URL"; auth_var="${up}_AUTH"; token_var="${up}_TOKEN"
      if [ -z "${!url_var:-}" ]; then
        echo "== $t: skipped ($url_var is not set; see scripts/bench-pacs.sh --docker)" >&2
        continue
      fi
      echo "== $t at ${!url_var}" >&2
      cred=()
      [ -n "${!auth_var:-}" ] && cred=(--auth "${!auth_var}")
      [ -n "${!token_var:-}" ] && cred=(--token "${!token_var}")
      python3 "$DRIVER" run --name "$t" --base "${!url_var}" "${cred[@]}" "${COMMON[@]}" \
        --out "$OUT/$t.json" || FAILED=1
      ;;
  esac
  [ -f "$OUT/$t.json" ] && RESULTS+=("$OUT/$t.json")
done

[ "${#RESULTS[@]}" -gt 0 ] || { echo "error: no results" >&2; exit 1; }
echo
echo "Dataset: $INSTANCES instances, ${SIZE}x${SIZE} 16-bit, STOW batch $BATCH; $ITERATIONS timed iterations after $WARMUP warmup; latencies in ms (p50 / p95 / p99)."
echo
python3 "$DRIVER" report "${RESULTS[@]}"
echo
echo "JSON results: $OUT" >&2
exit "$FAILED"
