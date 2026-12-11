#!/bin/sh
# Install the latest published tunnelserver release.
# POSIX sh; works on Linux (including RHEL/CentOS/Fedora) and macOS.
set -eu

REPO=tunnelserver

case "$(uname -s)" in
  Linux) os=linux ;;
  Darwin) os=darwin ;;
  *)
    echo "install: unsupported operating system: $(uname -s)" >&2
    echo "install: download the binary manually from https://github.com/rialsoft/$REPO/releases" >&2
    exit 1
    ;;
esac

case "$(uname -m)" in
  x86_64 | amd64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *)
    echo "install: unsupported architecture: $(uname -m)" >&2
    exit 1
    ;;
esac

asset="$REPO-$os-$arch"
base="https://github.com/rialsoft/$REPO/releases/latest/download"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0

echo "Downloading $asset ..."
if command -v curl >/dev/null 2>&1; then
  curl -fsSL "$base/$asset" -o "$tmp/$asset"
  curl -fsSL "$base/checksums.txt" -o "$tmp/checksums.txt"
elif command -v wget >/dev/null 2>&1; then
  wget -q -O "$tmp/$asset" "$base/$asset"
  wget -q -O "$tmp/checksums.txt" "$base/checksums.txt"
else
  echo "install: curl or wget is required" >&2
  exit 1
fi

expected=$(awk -v name="$asset" '$2 == name { print $1; exit }' "$tmp/checksums.txt")
if [ -z "$expected" ]; then
  echo "install: checksum for $asset not found in checksums.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$tmp/$asset" | awk '{print $1}')
elif command -v shasum >/dev/null 2>&1; then
  actual=$(shasum -a 256 "$tmp/$asset" | awk '{print $1}')
else
  echo "install: sha256sum or shasum is required" >&2
  exit 1
fi

if [ "$actual" != "$expected" ]; then
  echo "install: checksum mismatch (expected $expected, got $actual)" >&2
  exit 1
fi

dest=${RAYLTUNNEL_INSTALL_DIR:-/usr/local/bin}
if [ -w "$dest" ]; then
  install -m 0755 "$tmp/$asset" "$dest/$REPO"
elif command -v sudo >/dev/null 2>&1 && sudo -n true 2>/dev/null; then
  sudo install -m 0755 "$tmp/$asset" "$dest/$REPO"
else
  dest="$HOME/.local/bin"
  mkdir -p "$dest"
  install -m 0755 "$tmp/$asset" "$dest/$REPO"
  echo "NOTE: $dest may not be in PATH; add it with:"
  echo "  export PATH=\"$dest:\$PATH\""
fi

echo "Installed $REPO to $dest/$REPO"
