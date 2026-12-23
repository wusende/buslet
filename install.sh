#!/usr/bin/env bash
# Install buslet (the `bus` binary) into a local bin directory.
#
# Local source tree:
#   ./install.sh [--prefix DIR] [--no-build]
#
# Remote install from GitHub Releases (no Rust toolchain needed):
#   curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash
#   curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash -s -- --version v0.6.2
#
# Options:
#   --prefix DIR       Install directory (default: $BUSLET_PREFIX or ~/.local/bin)
#   --version TAG      Release tag for remote install (default: latest)
#   --repo OWNER/NAME  GitHub repository (default: $BUSLET_REPO or wusende/buslet)
#   --from-release     Force download from GitHub Releases (even in a source tree)
#   --no-build         Local mode: use existing target/release/bus without rebuilding
#   --no-skill         Do not install the agent skill (`bus skill install`)
#   --uninstall        Remove bus and its agent skill
#   --purge            With --uninstall: also remove the bus database and logs
#   -h, --help         Show this help
#
# Environment:
#   BUSLET_PREFIX, BUSLET_VERSION, BUSLET_REPO
#   BUSLET_RELEASE_BASE   mirror origin (e.g. https://gh-proxy.com) prepended to the
#                         github.com URL, for networks where GitHub is unreachable
set -euo pipefail

PREFIX="${BUSLET_PREFIX:-$HOME/.local/bin}"
REPO="${BUSLET_REPO:-wusende/buslet}"
VERSION="${BUSLET_VERSION:-latest}"
RELEASE_BASE="${BUSLET_RELEASE_BASE:-}"
MODE=auto
DO_BUILD=1
DO_SKILL=1
DO_UNINSTALL=0
DO_PURGE=0

usage() {
  cat <<'EOF'
Install buslet (the `bus` binary) into a local bin directory.

Usage:
  ./install.sh [--prefix DIR] [--no-build]
  curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash
  curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash -s -- --version v0.6.2

Options:
  --prefix DIR       Install directory (default: $BUSLET_PREFIX or ~/.local/bin)
  --version TAG      Release tag for remote install (default: latest)
  --repo OWNER/NAME  GitHub repository (default: $BUSLET_REPO or wusende/buslet)
  --from-release     Force download from GitHub Releases (even in a source tree)
  --no-build         Local mode: use existing target/release/bus without rebuilding
  --no-skill         Do not install the agent skill (`bus skill install`)
  --uninstall        Remove bus and its agent skill
  --purge            With --uninstall: also remove the bus database and logs
  -h, --help         Show this help

Environment:
  BUSLET_PREFIX, BUSLET_VERSION, BUSLET_REPO
  BUSLET_RELEASE_BASE   mirror origin (e.g. https://gh-proxy.com) prepended to the
                        github.com URL, for networks where GitHub is unreachable
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --prefix) PREFIX="${2:?--prefix requires a directory}"; shift 2 ;;
    --version) VERSION="${2:?--version requires a tag}"; shift 2 ;;
    --repo) REPO="${2:?--repo requires OWNER/NAME}"; shift 2 ;;
    --no-skill) DO_SKILL=0; shift ;;
    --uninstall) DO_UNINSTALL=1; shift ;;
    --purge) DO_PURGE=1; shift ;;
    --from-release) MODE=release; shift ;;
    --no-build) DO_BUILD=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown arg: $1" >&2; echo "Try --help for usage." >&2; exit 2 ;;
  esac
done

if [ "$DO_PURGE" -eq 1 ] && [ "$DO_UNINSTALL" -eq 0 ]; then
  echo "error: --purge requires --uninstall" >&2
  exit 2
fi

SCRIPT_DIR=""
if [ -n "${BASH_SOURCE[0]:-}" ] && [ -f "${BASH_SOURCE[0]}" ]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi

if [ "$MODE" = auto ]; then
  if [ -n "$SCRIPT_DIR" ] && [ -f "$SCRIPT_DIR/Cargo.toml" ] && [ -f "$SCRIPT_DIR/src/main.rs" ]; then
    MODE=local
  else
    MODE=release
  fi
fi

uninstall_buslet() {
  local bin="$PREFIX/bus"
  local data="$HOME/.agents/bus"
  if [ -x "$bin" ]; then
    "$bin" skill uninstall || echo "Note: 'bus skill uninstall' failed; remove ~/.agents/skills/buslet yourself."
  else
    echo "Not installed: $bin"
  fi
  if [ -e "$bin" ] || [ -L "$bin" ]; then
    rm -f "$bin"
    echo "✓ removed: $bin"
  fi
  if [ "$DO_PURGE" -eq 1 ]; then
    if [ -d "$data" ]; then
      rm -rf "$data"
      echo "✓ removed user data: $data"
    fi
  else
    echo "Kept user data (use --purge to remove): $data"
  fi
}

if [ "$DO_UNINSTALL" -eq 1 ]; then
  uninstall_buslet
  exit 0
fi

# A mirror origin such as https://ghfast.top takes the whole GitHub URL as its
# path; without one the canonical URL is used as is.
release_url() {
  if [ -n "$RELEASE_BASE" ]; then
    printf '%s/%s\n' "${RELEASE_BASE%/}" "$1"
  else
    printf '%s\n' "$1"
  fi
}

install_binary() {
  local src="$1"
  local dest="$PREFIX/bus"
  local tmp_dest="$PREFIX/.bus.install.$$"
  mkdir -p "$PREFIX"
  if [ -L "$dest" ]; then
    echo "Note: replacing symlink $dest (was -> $(readlink "$dest"))"
  fi
  install -m 755 "$src" "$tmp_dest"
  mv -f "$tmp_dest" "$dest"
  echo "✓ installed: $dest ($("$dest" --version))"
  case ":$PATH:" in
    *":$PREFIX:"*) ;;
    *)
      echo "Note: $PREFIX is not in your PATH. Add it to your shell config, e.g.:"
      echo "  export PATH=\"$PREFIX:\$PATH\""
      ;;
  esac
}

# `bus init` creates ~/.agents/bus/bus.db (idempotent); the skill is how agent
# CLIs learn the command set.
finish_install() {
  local bin="$PREFIX/bus"
  if ! "$bin" init; then
    echo "Note: 'bus init' failed; run it yourself before using bus."
  fi
  if [ "$DO_SKILL" -eq 0 ]; then
    echo "Skipped agent skill install (--no-skill)."
  elif ! "$bin" skill install; then
    echo "Note: 'bus skill install' failed; run it yourself."
  fi
}

if [ "$MODE" = local ]; then
  ROOT="$SCRIPT_DIR"
  if [ "$DO_BUILD" -eq 1 ]; then
    ( cd "$ROOT" && cargo build --release )
  fi
  BIN="$ROOT/target/release/bus"
  [ -x "$BIN" ] || { echo "cannot find $BIN; run cargo build --release first" >&2; exit 1; }
  install_binary "$BIN"
  finish_install
  exit 0
fi

# Remote mode: download a prebuilt binary from GitHub Releases.
if ! command -v curl >/dev/null 2>&1; then
  echo "error: curl is required for release installs" >&2
  exit 1
fi

os="$(uname -s)"
arch="$(uname -m)"

case "$os" in
  Linux)  os_part="unknown-linux-gnu" ;;
  Darwin) os_part="apple-darwin" ;;
  *) echo "error: unsupported OS: $os (supported: Linux, macOS)" >&2; exit 1 ;;
esac

case "$arch" in
  x86_64|amd64) arch_part="x86_64" ;;
  aarch64|arm64) arch_part="aarch64" ;;
  *) echo "error: unsupported architecture: $arch (supported: x86_64, aarch64)" >&2; exit 1 ;;
esac

asset="buslet-${arch_part}-${os_part}.tar.gz"

if [ "$VERSION" = latest ]; then
  url="$(release_url "https://github.com/$REPO/releases/latest/download/$asset")"
else
  case "$VERSION" in
    v*) tag="$VERSION" ;;
    *)  tag="v$VERSION" ;;
  esac
  url="$(release_url "https://github.com/$REPO/releases/download/$tag/$asset")"
fi

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/buslet-install.XXXXXX")"
trap 'rm -rf "$tmp_dir"' EXIT

echo "Downloading $asset ..."
if ! curl -fsSL --retry 3 --connect-timeout 15 -o "$tmp_dir/$asset" "$url"; then
  echo "error: could not download $url" >&2
  if [ -z "$RELEASE_BASE" ]; then
    echo "  if GitHub is unreachable, set BUSLET_RELEASE_BASE to a mirror origin such as https://gh-proxy.com" >&2
  fi
  exit 1
fi
curl -fsSL --retry 3 --connect-timeout 15 -o "$tmp_dir/$asset.sha256" "$url.sha256"

expected="$(awk 'NR==1 {print $1}' "$tmp_dir/$asset.sha256" | tr 'A-Z' 'a-z')"
case "$expected" in
  *[!0-9a-f]*|"") echo "error: invalid checksum file from $url.sha256" >&2; exit 1 ;;
esac
if [ "${#expected}" -ne 64 ]; then
  echo "error: invalid checksum file from $url.sha256" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  actual="$(sha256sum "$tmp_dir/$asset" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  actual="$(shasum -a 256 "$tmp_dir/$asset" | awk '{print $1}')"
else
  echo "error: sha256sum or shasum is required to verify the download" >&2
  exit 1
fi

if [ "$actual" != "$expected" ]; then
  echo "error: checksum mismatch for $asset" >&2
  echo "  expected: $expected" >&2
  echo "  actual:   $actual" >&2
  exit 1
fi

tar -xzf "$tmp_dir/$asset" -C "$tmp_dir"
[ -x "$tmp_dir/bus" ] || { echo "error: archive did not contain the bus binary" >&2; exit 1; }

# Run the new binary before it replaces an existing install: a build linked
# against a newer glibc must not leave a broken `bus` behind.
if ! "$tmp_dir/bus" --version >/dev/null 2>&1; then
  echo "error: the binary in $asset does not run on this system:" >&2
  "$tmp_dir/bus" --version 2>&1 | sed 's/^/  /' >&2 || true
  echo "  Linux x86_64 builds need glibc 2.35+ and arm64 builds glibc 2.39+; on older systems use: cargo install buslet" >&2
  exit 1
fi

install_binary "$tmp_dir/bus"
finish_install
