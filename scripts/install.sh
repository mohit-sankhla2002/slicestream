#!/usr/bin/env sh
# Cross-platform SliceStream installer for Linux and macOS.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/mohit-sankhla2002/slicestream/main/scripts/install.sh | sh
#   curl -fsSL ... | sh -s -- --version v0.1.0 --prefix ~/.local
set -eu

REPO="${SLICESTREAM_REPO:-mohit-sankhla2002/slicestream}"
VERSION="${SLICESTREAM_VERSION:-latest}"
PREFIX="${SLICESTREAM_PREFIX:-$HOME/.local}"

while [ $# -gt 0 ]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --prefix) PREFIX="$2"; shift 2 ;;
    --repo) REPO="$2"; shift 2 ;;
    -h|--help)
      echo "Usage: install.sh [--version vX.Y.Z|latest] [--prefix PATH] [--repo OWNER/REPO]"
      exit 0
      ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

OS="$(uname -s)"
ARCH="$(uname -m)"

case "${OS}/${ARCH}" in
  Linux/x86_64|Linux/amd64)     TARGET="x86_64-unknown-linux-gnu" ;;
  Linux/aarch64|Linux/arm64)    TARGET="aarch64-unknown-linux-gnu" ;;
  Darwin/arm64|Darwin/aarch64)  TARGET="aarch64-apple-darwin" ;;
  Darwin/x86_64)                TARGET="x86_64-apple-darwin" ;;
  *)
    echo "Unsupported platform: ${OS}/${ARCH}" >&2
    exit 1
    ;;
esac

if [ "$VERSION" = "latest" ]; then
  VERSION="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
    | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$VERSION" ]; then
    echo "Could not determine latest release tag for ${REPO}" >&2
    exit 1
  fi
fi

ARCHIVE="slicestream-${VERSION}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Downloading ${ARCHIVE} from ${REPO} (${VERSION})..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMP_DIR}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/SHA256SUMS.txt" -o "${TMP_DIR}/SHA256SUMS.txt"

EXPECTED="$(grep "  ${ARCHIVE}\$" "${TMP_DIR}/SHA256SUMS.txt" | awk '{print $1}' | head -n 1)"
if [ -z "$EXPECTED" ]; then
  EXPECTED="$(grep " ${ARCHIVE}\$" "${TMP_DIR}/SHA256SUMS.txt" | awk '{print $1}' | head -n 1)"
fi
if [ -z "$EXPECTED" ]; then
  echo "Checksum entry for ${ARCHIVE} not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "${TMP_DIR}/${ARCHIVE}" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 256 "${TMP_DIR}/${ARCHIVE}" | awk '{print $1}')"
else
  echo "Neither sha256sum nor shasum found; cannot verify download integrity" >&2
  exit 1
fi

if [ "$ACTUAL" != "$EXPECTED" ]; then
  echo "SHA-256 verification failed for ${ARCHIVE}!" >&2
  echo "  expected: ${EXPECTED}" >&2
  echo "  actual:   ${ACTUAL}" >&2
  exit 1
fi

tar -C "$TMP_DIR" -xzf "${TMP_DIR}/${ARCHIVE}"
SRC_DIR="${TMP_DIR}/slicestream-${VERSION}-${TARGET}"

INSTALL_SHARE="${PREFIX}/share/slicestream"
INSTALL_BIN="${PREFIX}/bin"
mkdir -p "$INSTALL_SHARE" "$INSTALL_BIN"

rm -rf "${INSTALL_SHARE}/web"
cp -R "${SRC_DIR}/web" "${INSTALL_SHARE}/web"
cp "${SRC_DIR}/slicestream.example.toml" "${INSTALL_SHARE}/slicestream.example.toml"
if [ -d "${SRC_DIR}/plugins" ]; then
  mkdir -p "${INSTALL_SHARE}/plugins"
  cp -R "${SRC_DIR}/plugins/"* "${INSTALL_SHARE}/plugins/"
fi
if [ -d "${SRC_DIR}/sdk" ]; then
  rm -rf "${INSTALL_SHARE}/sdk"
  cp -R "${SRC_DIR}/sdk" "${INSTALL_SHARE}/sdk"
fi
install -m 0755 "${SRC_DIR}/slicestream-server" "${INSTALL_BIN}/slicestream-server"

echo ""
echo "SliceStream ${VERSION} installed to ${INSTALL_BIN}/slicestream-server"
echo "Viewer assets installed to ${INSTALL_SHARE}/web"
echo "Bundled plugins installed to ${INSTALL_SHARE}/plugins"
echo "Polyglot SDKs (Python, JS/TS, Java) installed to ${INSTALL_SHARE}/sdk"
case ":${PATH}:" in
  *":${INSTALL_BIN}:"*) ;;
  *) echo "Add to PATH: export PATH=\"${INSTALL_BIN}:\$PATH\"" ;;
esac
echo "Run: slicestream-server serve"
