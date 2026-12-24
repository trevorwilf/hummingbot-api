#!/usr/bin/env bash
#
# set_engine.sh -- makes one build of the owner's engine the one that the image of this API installs.
#
#   bash scripts/set_engine.sh --wheel <file> --sha256 <SHA-256 of the file> --commit <full id of the engine's commit>
#
# It writes four files and nothing else:
#
#   vendor/<wheel>       the engine itself; Git ignores it
#   pyproject.toml       the entry `hummingbot` of [tool.uv.sources] and the entry `environments` of [tool.uv]
#   uv.lock              made by `uv lock` in a container, which needs the network
#   vendor/ENGINE.json   file name, SHA-256 and full commit
#
# uv works on copies in a temporary folder and sees nothing else of this checkout. The four files are written only after the
# new lock file was seen to name this wheel, so a run that is refused or fails before that changes nothing. A second run gives
# the same files.
set -euo pipefail

here="$(dirname "${BASH_SOURCE[0]}")"
root="$here/.."
. "$here/engine_common.sh"

# The image runs on Linux on x86_64 only. The wheel exists for nothing else, so a lock for every platform cannot be made.
ENVIRONMENTS="environments = [\"sys_platform == 'linux' and platform_machine == 'x86_64'\"]"

read_arguments "wheel sha256 commit" "" "$@"
need_tools awk docker sed sha256sum
sha256="${sha256,,}"
is_sha256 "$sha256" || fail "--sha256 must be 64 hexadecimal digits."
is_commit "$commit" || fail "--commit must be the full id of the engine's commit: 40 hexadecimal digits."
name="${wheel##*/}"
version="$(version_of_engine "$name" "$commit")"

# The lock file is written by the version of uv that reads it in the Dockerfile. That image holds uv alone; this one of the
# same version has the Python that uv asks for.
uv_version="$(sed -n 's/^FROM ghcr\.io\/astral-sh\/uv:\([0-9][0-9.]*\).*/\1/p' "$root/Dockerfile")"
[[ "$uv_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "The Dockerfile does not name one version of uv."
uv_image="ghcr.io/astral-sh/uv:$uv_version-python3.12-bookworm-slim"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
project="$work/project"
mkdir -p "$project/vendor"

cp -- "$wheel" "$project/vendor/$name" || fail "The wheel cannot be read."
check_sha256 "$project/vendor/$name" "$sha256" "The wheel"
cp "$root/.python-version" "$root/uv.lock" "$project/"

# Prints a TOML file in which one section has this line for this key: in place of the old one, or as its last entry.
set_entry() {  # file, section, key, line
  awk -v section="[$2]" -v key="$3" -v line="$4" '
    function blank_lines() { while (held > 0) { print ""; held-- } }
    function leave() {
      if (inside && !written) { print line; written = 1 }
      inside = 0
      blank_lines()
    }
    { sub(/\r$/, "") }
    inside && $0 == "" { held++; next }
    /^\[/ { leave(); inside = ($0 == section); if (inside) found = 1; print; next }
    { blank_lines() }
    inside && $0 ~ ("^" key "[ \t]*=") {
      if (substr($0, length($0)) != substr(line, length(line))) { broken = 1; exit }
      print line
      written = 1
      next
    }
    { print }
    END { if (!broken) leave(); if (broken || !found) exit 1 }
  ' "$1" || fail "pyproject.toml must have the section [$2], and its entry '$3', if there is one, on one line."
}
set_entry "$root/pyproject.toml" tool.uv environments "$ENVIRONMENTS" > "$work/pyproject.toml"
set_entry "$work/pyproject.toml" tool.uv.sources hummingbot "hummingbot = { path = \"vendor/$name\" }" > "$project/pyproject.toml"

# In Git Bash docker.exe needs the folder as Windows writes it, and the paths inside the container left alone.
mounted="$project"
if command -v cygpath > /dev/null; then
  mounted="$(cygpath -m "$project")"
fi
log "uv lock, in $uv_image"
MSYS_NO_PATHCONV=1 docker run --rm --volume "$mounted:/project" --workdir /project \
  --env UV_PYTHON_PREFERENCE=only-system --entrypoint uv "$uv_image" lock \
  || fail "uv made no lock file. Nothing was changed."
check_locked_engine "$project/uv.lock" "$version" "$name" "$sha256"

# "name version" for every package of a lock file.
locked_versions() {
  awk '
    { sub(/\r$/, "") }
    /^\[/ { package = ($0 == "[[package]]") }
    package && /^name = / { name = $3 }
    package && /^version = / { print name, $3 }
  ' "$1" | tr -d '"'
}
differences="$(
  { locked_versions "$root/uv.lock" | sed 's/^/before /'; locked_versions "$project/uv.lock" | sed 's/^/after /'; } | awk '
    {
      names[$2] = 1
      which = $1 " " $2
      if (which in versions) versions[which] = versions[which] ", " $3
      else versions[which] = $3
    }
    END {
      for (name in names) {
        before = (("before " name) in versions) ? versions["before " name] : "not there"
        after = (("after " name) in versions) ? versions["after " name] : "not there"
        if (before != after) print "  " name ": " before " -> " after
      }
    }' | sort
)"

engine_record "$name" "$sha256" "$commit" > "$work/ENGINE.json"
{
  cp "$project/vendor/$name" "$root/vendor/$name" &&
  cp "$project/pyproject.toml" "$project/uv.lock" "$root/" &&
  cp "$work/ENGINE.json" "$root/vendor/ENGINE.json"
} || fail "The files are only partly written. Run this again."

if [ -n "$differences" ]; then
  log "packages whose version differs from the lock file before:"
  echo "$differences"
else
  log "no package has another version than in the lock file before."
fi
log "the engine is $version. Commit pyproject.toml, uv.lock and vendor/ENGINE.json together."
