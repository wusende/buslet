#!/usr/bin/env bash
# Stage the single npm package under npm/dist/buslet.
#
# Every supported platform's binary is bundled in vendor/<platform>-<arch>/, so
# installing needs only the npm registry (and its mirrors) — no GitHub, no
# postinstall, no network at install time.
#
#   scripts/npm-pack.sh                        # fetch assets from GitHub Releases
#   scripts/npm-pack.sh --from-target          # use target/<triple>/release (native only)
#   scripts/npm-pack.sh --from-artifacts DIR   # use the archives uploaded by CI
#   scripts/npm-pack.sh --check-version        # only assert the manifests agree (CI)
#
# On networks where github.com is unreachable, point BUSLET_RELEASE_BASE at a
# release mirror that takes a full GitHub URL as its path (for example
# https://gh-proxy.com); it is prepended to the canonical release URL.
#
# Cargo.toml is the only place the version is written: staging stamps it into the
# built manifest and writes it back into the tracked one, and --check-version
# keeps that committed copy honest (CI's write-back never reaches the repo).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

usage() {
  sed -n '2,15p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

mode=release
artifacts_dir=
check_version=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --check-version) check_version=true ;;
    --from-target) mode=target ;;
    --from-release) mode=release ;;
    --from-artifacts)
      mode=artifacts
      artifacts_dir=${2:-}
      [ -n "$artifacts_dir" ] || { echo "--from-artifacts needs a directory" >&2; exit 2; }
      shift
      ;;
    -h | --help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done

version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n1)
[ -n "$version" ] || { echo "cannot read the package version from Cargo.toml" >&2; exit 1; }

if [ "$check_version" = true ]; then
  NPM_MANIFEST=npm/buslet/package.json NPM_VERSION=$version node -e '
    const fs = require("node:fs");
    const file = process.env.NPM_MANIFEST;
    const pkg = JSON.parse(fs.readFileSync(file, "utf8"));
    if (pkg.version !== process.env.NPM_VERSION) {
      console.error(`${file}: version ${pkg.version} != Cargo.toml ${process.env.NPM_VERSION}`);
      process.exit(1);
    }
  '
  echo "ok: npm/buslet/package.json is $version, matching Cargo.toml"
  exit 0
fi

# Local mode stages only what this machine has built, for testing the launcher;
# release and artifacts mode must cover every platform.
partial=false
[ "$mode" = target ] && partial=true

dist=npm/dist
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

rm -rf "$dist"
mkdir -p "$dist/buslet/vendor"

# npm vendor dir | rust target | binary name
platforms=(
  "linux-x64|x86_64-unknown-linux-gnu|bus"
  "linux-arm64|aarch64-unknown-linux-gnu|bus"
  "darwin-x64|x86_64-apple-darwin|bus"
  "darwin-arm64|aarch64-apple-darwin|bus"
)

extract() {
  local archive=$1 dest=$2
  mkdir -p "$dest"
  case "$archive" in
    *.tar.gz) tar -xzf "$archive" -C "$dest" ;;
    *) echo "unsupported archive: $archive" >&2; return 1 ;;
  esac
}

checksum() {
  if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

host=
if [ "$mode" = target ]; then
  host=$(rustc -vV | sed -n 's/^host: //p')
  [ -n "$host" ] || { echo "cannot determine host triple (rustc -vV)" >&2; exit 1; }
fi

# The canonical release URL, optionally fronted by a mirror such as
# https://ghfast.top (which expects the whole GitHub URL as its path).
release_base=
if [ "$mode" = release ]; then
  release_base="https://github.com/wusende/buslet/releases/download/v$version"
  if [ -n "${BUSLET_RELEASE_BASE:-}" ]; then
    release_base="${BUSLET_RELEASE_BASE%/}/$release_base"
  fi
fi

echo "staging buslet $version for npm (source: $mode${release_base:+ via $release_base})"

for entry in "${platforms[@]}"; do
  IFS='|' read -r slug target bin <<<"$entry"

  asset="buslet-$target.tar.gz"
  dest="$dist/buslet/vendor/$slug"
  mkdir -p "$dest"

  case "$mode" in
    target)
      src="target/$target/release/$bin"
      if [ "$target" = "$host" ] && [ ! -f "$src" ]; then
        src="target/release/$bin"
      fi
      if [ ! -f "$src" ]; then
        if [ "$partial" = true ]; then
          echo "  skipping $slug (no $src)"
          rmdir "$dest" 2>/dev/null || true
          continue
        fi
        echo "missing $src — build that target first" >&2
        exit 1
      fi
      cp "$src" "$dest/$bin"
      ;;
    artifacts)
      archive="$artifacts_dir/$asset"
      [ -f "$archive" ] || { echo "missing $archive" >&2; exit 1; }
      extract "$archive" "$tmp/$slug"
      cp "$tmp/$slug/$bin" "$dest/$bin"
      ;;
    release)
      base="$release_base"
      curl -fsSL --retry 3 --retry-delay 2 -o "$tmp/$asset" "$base/$asset"
      curl -fsSL --retry 3 --retry-delay 2 -o "$tmp/$asset.sha256" "$base/$asset.sha256"

      expected=$(cut -d' ' -f1 "$tmp/$asset.sha256" | tr -d '[:space:]' | tr 'A-Z' 'a-z')
      actual=$(checksum "$tmp/$asset")
      [ "$expected" = "$actual" ] || {
        echo "checksum mismatch for $asset: expected $expected, got $actual" >&2
        exit 1
      }

      extract "$tmp/$asset" "$tmp/$slug"
      cp "$tmp/$slug/$bin" "$dest/$bin"
      ;;
  esac

  chmod 755 "$dest/$bin"
done

# The launcher package itself: manifest + bin from npm/buslet, README/LICENSE
# for the registry page.
cp -R npm/buslet/. "$dist/buslet/"
cp README.md LICENSE "$dist/buslet/"

sync_manifest() {
  NPM_MANIFEST=$1 NPM_VERSION=$version node -e '
    const fs = require("node:fs");
    const file = process.env.NPM_MANIFEST;
    const version = process.env.NPM_VERSION;
    const pkg = JSON.parse(fs.readFileSync(file, "utf8"));
    const before = pkg.version;
    pkg.version = version;
    fs.writeFileSync(file, JSON.stringify(pkg, null, 2) + "\n");
    if (before !== version) console.error(`  ${file}: ${before} -> ${version}`);
  '
}

sync_manifest "$dist/buslet/package.json"
sync_manifest npm/buslet/package.json

# Fail before publishing, not after.
NPM_DIST=$dist NPM_VERSION=$version NPM_ALLOW_PARTIAL=$([ "$partial" = true ] && echo 1 || echo 0) node -e '
  const fs = require("node:fs");
  const path = require("node:path");
  const dist = process.env.NPM_DIST;
  const version = process.env.NPM_VERSION;
  const allowPartial = process.env.NPM_ALLOW_PARTIAL === "1";
  const pkgDir = path.join(dist, "buslet");
  const problems = [];

  const pkg = JSON.parse(fs.readFileSync(path.join(pkgDir, "package.json"), "utf8"));
  if (pkg.name !== "@wusende/buslet") problems.push(`package.json says ${pkg.name}`);
  if (pkg.version !== version) problems.push(`version ${pkg.version} != ${version}`);
  if (pkg.optionalDependencies) problems.push("optionalDependencies must be empty (binaries are bundled)");
  if (!fs.existsSync(path.join(pkgDir, "bin", "bus.js"))) problems.push("bin/bus.js is missing");

  const expected = ["linux-x64", "linux-arm64", "darwin-x64", "darwin-arm64"];
  const present = [];
  let total = 0;
  for (const slug of expected) {
    const file = path.join(pkgDir, "vendor", slug, "bus");
    if (!fs.existsSync(file)) {
      if (!allowPartial) problems.push(`vendor/${slug}/bus is missing`);
      continue;
    }
    const size = fs.statSync(file).size;
    if (size < 1_000_000) problems.push(`vendor/${slug}/bus is only ${size} bytes`);
    total += size;
    present.push(slug);
  }
  if (problems.length) {
    console.error(problems.map((p) => `  - ${p}`).join("\n"));
    process.exit(1);
  }
  const kind = allowPartial ? "partial: local platform only" : "all platforms";
  console.log(`ok: @wusende/buslet@${version}, ${kind}, ${present.length}/4 platforms, ${(total / 1048576).toFixed(1)} MB unpacked`);
'
