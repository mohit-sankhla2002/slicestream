#!/usr/bin/env bash
# Package a self-contained SliceStream release tarball for Linux or macOS
# including the server binary, web console, and bundled plugins
# (`event-bridge`, `orthanc-compat`, and universal `modality-router` WASM).
set -euo pipefail

VERSION=""
TARGET=""
BINARY=""
EVENT_BRIDGE_BIN=""
ORTHANC_COMPAT_BIN=""
WASM_PLUGIN_DIR=""
OUT_DIR="dist/release"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --target) TARGET="$2"; shift 2 ;;
    --binary) BINARY="$2"; shift 2 ;;
    --event-bridge-bin) EVENT_BRIDGE_BIN="$2"; shift 2 ;;
    --orthanc-compat-bin) ORTHANC_COMPAT_BIN="$2"; shift 2 ;;
    --wasm-plugin-dir) WASM_PLUGIN_DIR="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$VERSION" || -z "$TARGET" || -z "$BINARY" ]]; then
  echo "Usage: $0 --version vX.Y.Z --target <triple> --binary <path> [--event-bridge-bin <path>] [--orthanc-compat-bin <path>] [--wasm-plugin-dir <dir>] [--out-dir <dir>]" >&2
  exit 1
fi

if [[ ! -f "$BINARY" ]]; then
  echo "Binary not found: $BINARY" >&2
  exit 1
fi

ARCHIVE_NAME="slicestream-${VERSION}-${TARGET}"
STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "$STAGE_DIR"' EXIT

PKG_DIR="${STAGE_DIR}/${ARCHIVE_NAME}"
mkdir -p "$PKG_DIR" "$OUT_DIR"

install -m 0755 "$BINARY" "${PKG_DIR}/slicestream-server"
cp -a web "${PKG_DIR}/web"
rm -rf "${PKG_DIR}/web/tests"
cp slicestream.example.toml README.md LICENSE-MIT LICENSE-APACHE "${PKG_DIR}/"
if [[ -f docs/PLUGINS.md ]]; then
  cp docs/PLUGINS.md "${PKG_DIR}/PLUGINS.md"
fi

if [[ -n "$EVENT_BRIDGE_BIN" && -f "$EVENT_BRIDGE_BIN" ]]; then
  mkdir -p "${PKG_DIR}/plugins/event-bridge"
  install -m 0755 "$EVENT_BRIDGE_BIN" "${PKG_DIR}/plugins/event-bridge/slicestream-plugin-event-bridge"
  cp plugins/bundled/event-bridge/plugin.toml "${PKG_DIR}/plugins/event-bridge/plugin.toml"
fi

if [[ -n "$ORTHANC_COMPAT_BIN" && -f "$ORTHANC_COMPAT_BIN" ]]; then
  mkdir -p "${PKG_DIR}/plugins/orthanc-compat"
  install -m 0755 "$ORTHANC_COMPAT_BIN" "${PKG_DIR}/plugins/orthanc-compat/slicestream-plugin-orthanc-compat"
  cp plugins/bundled/orthanc-compat/plugin.toml "${PKG_DIR}/plugins/orthanc-compat/plugin.toml"
fi

if [[ -n "$WASM_PLUGIN_DIR" && -f "${WASM_PLUGIN_DIR}/plugin.wasm" ]]; then
  mkdir -p "${PKG_DIR}/plugins/modality-router"
  cp "${WASM_PLUGIN_DIR}/plugin.wasm" "${PKG_DIR}/plugins/modality-router/plugin.wasm"
  cp "${WASM_PLUGIN_DIR}/plugin.toml" "${PKG_DIR}/plugins/modality-router/plugin.toml"
fi

# Bundle zero-dependency Python, JavaScript/TypeScript, and Java SDKs directly in every OS pack.
if [[ -d sdk ]]; then
  mkdir -p "${PKG_DIR}/sdk"
  cp -a sdk/python "${PKG_DIR}/sdk/python"
  cp -a sdk/typescript "${PKG_DIR}/sdk/typescript"
  cp -a sdk/java "${PKG_DIR}/sdk/java"
  rm -rf "${PKG_DIR}/sdk/python/tests" "${PKG_DIR}/sdk/typescript/tests" "${PKG_DIR}/sdk/java/src/test"
  find "${PKG_DIR}/sdk" -type d -name '__pycache__' -exec rm -rf {} +
fi

# Bundle ready-to-run polyglot example plugins (Python, Node.js/TS, Java).
for example in qa-filter-python audit-notifier-ts event-logger-java; do
  if [[ -d "plugins/examples/${example}" ]]; then
    mkdir -p "${PKG_DIR}/plugins/examples"
    cp -a "plugins/examples/${example}" "${PKG_DIR}/plugins/examples/${example}"
  fi
done

OUT_FILE="${OUT_DIR}/${ARCHIVE_NAME}.tar.gz"
tar -C "$STAGE_DIR" -czf "$OUT_FILE" "$ARCHIVE_NAME"
echo "Packaged ${OUT_FILE}"
