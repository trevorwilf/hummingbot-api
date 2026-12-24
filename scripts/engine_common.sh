# What set_engine.sh and build_image.sh have in common. Both source this file; it does nothing on its own.

export LC_ALL=C  # [a-f] means the same everywhere, and sort goes by bytes
umask 022

log() { echo "[${0##*/}] $*"; }
fail() { echo "[${0##*/}] ERROR: $*" >&2; exit 1; }

need_tools() {
  local tool
  for tool in "$@"; do
    command -v "$tool" > /dev/null || fail "'$tool' is needed and is not on the search path."
  done
}

# Puts the value of every "--some-name value" into the variable some_name.
read_arguments() {  # the names that must be there, the names that may be there, the arguments
  local required="$1" optional="$2" name variable
  shift 2
  for name in $required $optional; do
    printf -v "${name//-/_}" '%s' ''
  done
  while [ $# -gt 0 ]; do
    name="${1#--}"
    [[ "$1" == --?* && " $required $optional " == *" $name "* ]] \
      || fail "Unknown argument '$1'. The arguments are listed at the head of the script."
    [ $# -ge 2 ] || fail "--$name needs a value."
    printf -v "${name//-/_}" '%s' "$2"
    shift 2
  done
  for name in $required; do
    variable="${name//-/_}"
    [ -n "${!variable}" ] || fail "--$name is missing."
  done
}

is_commit() { [[ "$1" =~ ^[0-9a-f]{40}$ ]]; }
is_sha256() { [[ "$1" =~ ^[0-9a-f]{64}$ ]]; }

sha256_of() { sha256sum < "$1" | cut -d ' ' -f 1; }

check_sha256() {  # file, the expected SHA-256, what to call the file
  local actual
  actual="$(sha256_of "$1")"
  [ "$actual" = "$2" ] || fail "$3 has the SHA-256 $actual, not $2."
}

# Prints the version in the name of the engine's wheel. The name goes into TOML, JSON and paths, so it is checked as a whole.
version_of_engine() {  # file name, full commit of the engine
  local pattern='^hummingbot-([0-9][0-9A-Za-z.]*\+nonkyc\.([0-9a-f]{7,40}))-[0-9A-Za-z_.]+-[0-9A-Za-z_.]+-[0-9A-Za-z_.]*linux[0-9A-Za-z_.]*_x86_64\.whl$'
  [[ "$1" =~ $pattern ]] \
    || fail "'$1' is not the owner's engine for Linux on x86_64: hummingbot-<version>+nonkyc.<start of the commit>-...x86_64.whl"
  [[ "$2" == "${BASH_REMATCH[2]}"* ]] || fail "'$1' was not built from the commit $2."
  echo "${BASH_REMATCH[1]}"
}

# vendor/ENGINE.json, and one field of it as this function wrote it.
engine_record() {  # file name, SHA-256, full commit
  printf '{\n  "file": "%s",\n  "sha256": "%s",\n  "commit": "%s"\n}\n' "$1" "$2" "$3"
}
engine_record_field() {  # file, field
  unix_lines "$1" | sed -n 's/^  "'"$2"'": "\([^"]*\)",\{0,1\}$/\1/p'
}
# Whether the file is, byte for byte, the record of these values, which engine_record_field took from it. The bytes go through
# pipes only: a shell variable would lose a zero byte, and the record would then look better than it is. JSON allows no control
# character inside a value.
is_engine_record() {  # file, file name, SHA-256, full commit
  is_sha256 "$3" && is_commit "$4" && [[ "$2" != *[[:cntrl:]]* ]] \
    && [ "$(unix_lines "$1" | sha256sum)" = "$(engine_record "$2" "$3" "$4" | sha256sum)" ]
}
# The file with the line ends of Unix. Git for Windows may end a line with a carriage return; one anywhere else stays.
unix_lines() { sed $'s/\r$//' < "$1"; }

# Refuses a lock file that names any other engine than this one: another version, another source, another or a second file.
# The list of wheels is compared as a whole, line by line as uv writes it, so a line that is only a comment does not count.
check_locked_engine() {  # lock file, version, file name, SHA-256
  local expected locked
  expected="version = \"$2\"
source = { path = \"vendor/$3\" }
wheels = [
    { filename = \"$3\", hash = \"sha256:$4\" },
]"
  locked="$(awk '
    { sub(/\r$/, "") }
    /^\[/ { engine = 0; wheels = 0 }
    /^name = / { engine = ($0 == "name = \"hummingbot\"") }
    engine && /^wheels = / { wheels = 1 }
    engine && (wheels || /^(version|source|sdist) = /) { print }
    /^\]/ { wheels = 0 }
  ' "$1")"
  [ "$locked" = "$expected" ] || fail "uv.lock does not name the engine $3 with the SHA-256 $4. It names:
$locked"
}
