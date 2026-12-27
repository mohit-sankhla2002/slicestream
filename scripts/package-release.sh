#!/usr/bin/env bash
# Package a self-contained SliceStream release tarball for Linux or macOS.
set -euo pipefail

VERSION=""
TARGET=""
BINARY=""
WASM_PLUGIN_DIR=""
OUT_DIR="dist/release"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --target) TARGET="$2"; shift 2 ;;
    --binary) BINARY="$2"; shift 2 ;;
    --wasm-plugin-dir) WASM_PLUGIN_DIR="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$VERSION" || -z "$TARGET" || -z "$BINARY" ]]; then
  echo "Usage: $0 --version vX.Y.Z --target <triple> --binary <path> [--wasm-plugin-dir <dir>] [--out-dir <dir>]" >&2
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

if [[ -n "$WASM_PLUGIN_DIR" && -f "${WASM_PLUGIN_DIR}/plugin.wasm" ]]; then
  mkdir -p "${PKG_DIR}/plugins/modality-router"
  cp "${WASM_PLUGIN_DIR}/plugin.wasm" "${PKG_DIR}/plugins/modality-router/plugin.wasm"
  cp "${WASM_PLUGIN_DIR}/plugin.toml" "${PKG_DIR}/plugins/modality-router/plugin.toml"
fi

OUT_FILE="${OUT_DIR}/${ARCHIVE_NAME}.tar.gz"
tar -C "$STAGE_DIR" -czf "$OUT_FILE" "$ARCHIVE_NAME"
echo "Packaged ${OUT_FILE}"
