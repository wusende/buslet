#!/usr/bin/env bash
# Install the buslet agent skill into ~/.agents/skills/buslet and symlink it
# into existing Claude Code / Codex / opencode skills directories.
#
#   scripts/install-skill.sh             # install + symlink existing CLIs
#   scripts/install-skill.sh --no-link   # copy only to ~/.agents/skills/buslet
#   scripts/install-skill.sh --dir PATH  # custom shared skills directory
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
src="skills/buslet/SKILL.md"
[ -f "$src" ] || { echo "missing $src" >&2; exit 1; }

dest_dir="${HOME}/.agents/skills/buslet"
link=true
while [ "$#" -gt 0 ]; do
  case "$1" in
    --no-link) link=false ;;
    --dir)
      [ -n "${2:-}" ] || { echo "--dir needs a path" >&2; exit 2; }
      dest_dir="$2"
      shift
      ;;
    -h | --help)
      sed -n '2,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done

mkdir -p "$dest_dir"
install -m 644 "$src" "$dest_dir/SKILL.md"
echo "installed $dest_dir/SKILL.md"

if [ "$link" = true ]; then
  for cli_dir in \
    "${HOME}/.claude/skills" \
    "${HOME}/.codex/skills" \
    "${HOME}/.config/opencode/skills"; do
    [ -d "$cli_dir" ] || continue
    target="$cli_dir/buslet"
    if [ -e "$target" ] && [ ! -L "$target" ]; then
      echo "skip $target (exists and is not a symlink)"
      continue
    fi
    ln -sfn "$dest_dir" "$target"
    echo "linked $target -> $dest_dir"
  done
fi
