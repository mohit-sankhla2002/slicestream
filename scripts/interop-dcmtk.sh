#!/usr/bin/env bash
# Interoperability check: DCMTK storescu/echoscu/findscu/getscu/movescu against slicestream-server.
set -euo pipefail

HTTP_PORT="${HTTP_PORT:-18080}"
DIMSE_PORT="${DIMSE_PORT:-11112}"
DEST_PORT="${DEST_PORT:-11113}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER="$ROOT_DIR/target/debug/slicestream-server"

for tool in storescu echoscu findscu movescu getscu storescp curl; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "error: required tool '$tool' not found (install dcmtk and curl)" >&2
    exit 2
  }
done

cd "$ROOT_DIR"
cargo build -q -p slicestream-server

TMP="$(mktemp -d)"
SERVER_PID=""
STORESCP_PID=""
cleanup() {
  if [ -n "$STORESCP_PID" ]; then kill "$STORESCP_PID" 2>/dev/null || true; wait "$STORESCP_PID" 2>/dev/null || true; fi
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; fi
  rm -rf "$TMP"
}
trap cleanup EXIT

echo "== 1. generate 20 phantom slices"
mkdir -p "$TMP/phantom"
cargo run -q -p slicestream-core --example make_phantom -- "$TMP/phantom" 20
mapfile -t FILES < <(ls "$TMP"/phantom/*.dcm | sort)
[ "${#FILES[@]}" -eq 20 ] || { echo "expected 20 files, got ${#FILES[@]}" >&2; exit 1; }

echo "== 2. start server"
cat > "$TMP/config.toml" <<CFG
[storage]
root = "$TMP/storage"

[http]
addr = "127.0.0.1:$HTTP_PORT"

[dimse]
addr = "127.0.0.1:$DIMSE_PORT"
ae_title = "SLICESTREAM"

[[dimse.move_destinations]]
ae_title = "DESTSCP"
addr = "127.0.0.1:$DEST_PORT"
CFG
"$SERVER" --config "$TMP/config.toml" serve >"$TMP/server.log" 2>&1 &
SERVER_PID=$!
up=0
for _ in $(seq 1 100); do
  if curl -sf "http://127.0.0.1:$HTTP_PORT/api/series" >/dev/null 2>&1; then up=1; break; fi
  kill -0 "$SERVER_PID" 2>/dev/null || { echo "server exited early" >&2; cat "$TMP/server.log" >&2; exit 1; }
  sleep 0.1
done
[ "$up" -eq 1 ] || { echo "server did not become ready in 10 s" >&2; cat "$TMP/server.log" >&2; exit 1; }

echo "== 3. C-ECHO"
echoscu -aec SLICESTREAM 127.0.0.1 "$DIMSE_PORT"

echo "== 4. C-STORE first 10 (default transfer syntaxes)"
storescu -aec SLICESTREAM 127.0.0.1 "$DIMSE_PORT" "${FILES[@]:0:10}"

echo "== 5. C-STORE next 10 (-xi, implicit VR LE only)"
storescu -aec SLICESTREAM -xi 127.0.0.1 "$DIMSE_PORT" "${FILES[@]:10:10}"

echo "== 6. duplicate via HTTP"
resp="$(curl -sf --data-binary @"${FILES[0]}" -H 'Content-Type: application/dicom' "http://127.0.0.1:$HTTP_PORT/api/instances")"
echo "$resp"
echo "$resp" | grep -q '"status":"duplicate"' || { echo "expected duplicate status" >&2; exit 1; }

echo "== 7. series slice count"
series="$(curl -sf "http://127.0.0.1:$HTTP_PORT/api/series")"
echo "$series"
echo "$series" | tr -d ' ' | grep -q '"sliceCount":20' || { echo "expected sliceCount 20" >&2; exit 1; }

echo "== 8. wrong called AE title is rejected"
set +e
storescu -aec WRONG 127.0.0.1 "$DIMSE_PORT" "${FILES[0]}" >"$TMP/wrong.log" 2>&1
rc=$?
set -e
if [ "$rc" -eq 0 ]; then echo "expected non-zero exit for wrong AE title" >&2; exit 1; fi
echo "storescu exited $rc as expected"

echo "== 9. C-FIND (Study Root and Patient Root)"
find_study="$(findscu -S +sr -aet INTEROP -aec SLICESTREAM \
  -k QueryRetrieveLevel=STUDY \
  -k StudyInstanceUID="" \
  -k StudyDate="" \
  -k PatientName="" \
  127.0.0.1 "$DIMSE_PORT" 2>&1)"
echo "$find_study"
echo "$find_study" | grep -q "PHANTOM\^SYNTHETIC" || {
  echo "expected PHANTOM^SYNTHETIC in Study Root C-FIND output" >&2
  exit 1
}
STUDY_UID="$(printf '%s\n' "$find_study" | sed -n 's/.*\[\([0-9][0-9.]*\)\].*StudyInstanceUID.*/\1/p' | head -n1)"
[ -n "$STUDY_UID" ] || {
  echo "failed to extract StudyInstanceUID from Study Root C-FIND output" >&2
  exit 1
}

find_patient="$(findscu -P +sr -aet INTEROP -aec SLICESTREAM \
  -k QueryRetrieveLevel=PATIENT \
  -k PatientID="" \
  -k PatientName="" \
  127.0.0.1 "$DIMSE_PORT" 2>&1)"
echo "$find_patient"
echo "$find_patient" | grep -q "PHANTOM\^SYNTHETIC" || {
  echo "expected PHANTOM^SYNTHETIC in Patient Root C-FIND output" >&2
  exit 1
}

echo "== 10. C-GET (Study Root)"
mkdir -p "$TMP/get_out"
getscu -S +B -aet INTEROP -aec SLICESTREAM \
  -k QueryRetrieveLevel=STUDY \
  -k StudyInstanceUID="$STUDY_UID" \
  -od "$TMP/get_out" \
  127.0.0.1 "$DIMSE_PORT"
get_count="$(find "$TMP/get_out" -maxdepth 1 -type f | wc -l | tr -d ' ')"
echo "C-GET received $get_count files"
[ "$get_count" -eq 20 ] || {
  echo "expected 20 files from C-GET, got $get_count" >&2
  exit 1
}

echo "== 11. C-MOVE (Study Root -> DESTSCP)"
mkdir -p "$TMP/move_out"
storescp -aet DESTSCP -od "$TMP/move_out" "$DEST_PORT" >"$TMP/storescp.log" 2>&1 &
STORESCP_PID=$!
dest_up=0
for _ in $(seq 1 50); do
  if echoscu -aet INTEROP -aec DESTSCP 127.0.0.1 "$DEST_PORT" >/dev/null 2>&1; then
    dest_up=1
    break
  fi
  kill -0 "$STORESCP_PID" 2>/dev/null || {
    echo "storescp exited early" >&2
    cat "$TMP/storescp.log" >&2
    exit 1
  }
  sleep 0.1
done
[ "$dest_up" -eq 1 ] || {
  echo "storescp did not become ready in 5 s" >&2
  cat "$TMP/storescp.log" >&2
  exit 1
}
movescu -S -aet INTEROP -aec SLICESTREAM -aem DESTSCP \
  -k QueryRetrieveLevel=STUDY \
  -k StudyInstanceUID="$STUDY_UID" \
  127.0.0.1 "$DIMSE_PORT"
move_count="$(find "$TMP/move_out" -maxdepth 1 -type f | wc -l | tr -d ' ')"
echo "C-MOVE received $move_count files"
[ "$move_count" -eq 20 ] || {
  echo "expected 20 files from C-MOVE, got $move_count" >&2
  exit 1
}
kill "$STORESCP_PID" 2>/dev/null || true
wait "$STORESCP_PID" 2>/dev/null || true
STORESCP_PID=""

echo "interop OK"
