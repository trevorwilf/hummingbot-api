#!/usr/bin/env bash
#
# build_image.sh -- builds the image of this API from the archive of one commit and checks it before it gets its name.
#
#   git archive --format=tar --output=<archive> <commit>
#   bash scripts/build_image.sh --commit <full id of the API's commit> \
#     --archive <archive, .tar or .tar.gz> --archive-sha256 <SHA-256 of the archive> \
#     --engine-wheel <the wheel that vendor/ENGINE.json of that commit names> \
#     --builder-digest sha256:<...> --runtime-digest sha256:<...> --uv-digest sha256:<...> \
#     [--save <file>]
#
# The three digests pin the images that the Dockerfile names: Python for the builder stage, Python for the runtime stage, uv.
# --save also writes the image to a file, and its checksum to <file>.sha256.
#
# The image has one name, hummingbot-api-nonkyc:<first 12 digits of the commit>, and that name never moves: the script stops
# when it exists, and gives it only to an image that passed every check. One that failed stays without a name. No other image
# and no other container is touched, and nothing is pushed. Only the build steps that download packages have a network.
set -euo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/engine_common.sh"

read_arguments "commit archive archive-sha256 engine-wheel builder-digest runtime-digest uv-digest" "save" "$@"
need_tools awk docker gzip sed sha256sum tar
is_commit "$commit" || fail "--commit must be the full id of the commit: 40 hexadecimal digits."
archive_sha256="${archive_sha256,,}"
is_sha256 "$archive_sha256" || fail "--archive-sha256 must be 64 hexadecimal digits."
for name in builder runtime uv; do
  digest="${name}_digest"
  [[ "${!digest}" == sha256:* ]] && is_sha256 "${!digest#sha256:}" \
    || fail "--$name-digest must be 'sha256:' and 64 hexadecimal digits."
done
if [ -n "$save" ]; then
  [ -d "$(dirname -- "$save")" ] || fail "The folder of --save does not exist."
  for path in "$save" "$save.sha256"; do
    [ ! -e "$path" ] && [ ! -L "$path" ] || fail "'$path' exists and is not overwritten."
  done
fi
image="hummingbot-api-nonkyc:${commit:0:12}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
source="$work/source"
mkdir "$source"

# The archive: the bytes that were asked for, and made by Git from that commit. `git archive` begins the tar file with a global
# header, which has the type g at byte 156, and the id of the commit is its record.
cp -- "$archive" "$work/archive" || fail "The archive cannot be read."
check_sha256 "$work/archive" "$archive_sha256" "The archive"
if gzip -t < "$work/archive" 2> /dev/null; then
  gzip -dc < "$work/archive" > "$work/source.tar"
else
  mv "$work/archive" "$work/source.tar"
fi
bytes_of_tar() { head -c "$(($1 + $2))" "$work/source.tar" | tail -c "$2" | tr -d '\0'; }  # offset, length
[ "$(bytes_of_tar 156 1) $(bytes_of_tar 512 52)" = "g 52 comment=$commit" ] \
  || fail "The archive was not made by 'git archive' from the commit $commit."
# Files and folders only: through a link the wheel below could be written to a place outside the temporary folder.
others="$(tar -tvf - < "$work/source.tar" | awk '!/^[-d]/')" || fail "The archive cannot be read as a tar file."
[ -z "$others" ] || fail "The archive has a link or a special file and is not unpacked: $others"
tar -xf - -C "$source" < "$work/source.tar" || fail "The archive cannot be unpacked."

# The engine: the wheel, vendor/ENGINE.json and uv.lock of the commit have to agree.
for path in Dockerfile uv.lock vendor/ENGINE.json; do
  [ -f "$source/$path" ] || fail "The commit has no $path. scripts/set_engine.sh sets the engine."
done
engine_file="$(engine_record_field "$source/vendor/ENGINE.json" file)"
engine_sha256="$(engine_record_field "$source/vendor/ENGINE.json" sha256)"
engine_commit="$(engine_record_field "$source/vendor/ENGINE.json" commit)"
is_engine_record "$source/vendor/ENGINE.json" "$engine_file" "$engine_sha256" "$engine_commit" \
  || fail "vendor/ENGINE.json is not as scripts/set_engine.sh writes it."
engine_version="$(version_of_engine "$engine_file" "$engine_commit")"
check_locked_engine "$source/uv.lock" "$engine_version" "$engine_file" "$engine_sha256"
cp -- "$engine_wheel" "$source/vendor/$engine_file" || fail "The wheel of the engine cannot be read."
check_sha256 "$source/vendor/$engine_file" "$engine_sha256" "The wheel of the engine"

# Every image that the Dockerfile takes has to be one that a digest of this call pins. So it has three FROM lines, each with the
# digest of its own, declared by ARG before the first of them, and `from=` names a stage above. The digest follows a plain name:
# inside another `${...}` it could be there to read and still not count.
# The instructions are read as Docker reads them: a backslash at the end joins a line to the next one, past empty lines and
# comments, and quotes and backslashes inside a word do not count. What could make Docker read them in another way is refused:
# a syntax line (it fetches the program that reads the Dockerfile), an escape line (it names another sign than the backslash),
# text after `<<` (its lines are no instructions), a line that does not begin with the name of an instruction, and, outside of
# comments, a character that is not plain text: Docker takes more of them for a space than awk does.
unpinned="$(awk '
  function check(line,    words, name, pin, tag, rest) {
    split(line, words)
    if (words[1] !~ /^[A-Za-z]+$/ || line ~ /<</) { print line; return }
    if (toupper(words[1]) == "ARG" && !images) { name = words[2]; sub(/[=].*/, "", name); declared[name] = 1 }
    if (toupper(words[1]) == "FROM") {
      name = digests[++images] "_DIGEST"
      pin = "${" name ":+@$" name "}"
      tag = substr(words[2], 1, length(words[2]) - length(pin))
      if (!(name in declared) || words[2] != (tag pin) || tag !~ /^[A-Za-z0-9._:\/-]+$/) print line
      if (toupper(words[3]) == "AS") stages[tolower(words[4])] = 1
      return
    }
    rest = tolower(line)
    gsub(/["\047\\]/, "", rest)
    while (match(rest, /from=[^ \t,]*/)) {
      if (!(substr(rest, RSTART + 5, RLENGTH - 5) in stages)) { print line; return }
      rest = substr(rest, RSTART + RLENGTH)
    }
  }
  BEGIN { split("UV BUILDER RUNTIME", digests) }
  { sub(/\r+$/, "") }
  tolower($0) ~ /^[^a-z]*(syntax|escape)[^a-z]*=/ { print; next }
  /^[ \t]*(#|$)/ { next }
  /[^ -~\t]/ { print; next }
  /(^|[^\\])\\[ \t]*$/ { sub(/\\[ \t]*$/, ""); joined = joined $0; next }
  { check(joined $0); joined = "" }
  END {
    if (joined != "") check(joined)
    if (images != 3) print "it has " (images + 0) " FROM lines, not three"
  }
' "$source/Dockerfile")"
[ -z "$unpinned" ] \
  || fail "The Dockerfile of the commit does not use the three digests, or takes an image without a digest: $unpinned"

refuse_a_name_in_use() {
  local existing
  existing="$(docker image ls --quiet "$image")" || fail "Docker does not say whether $image exists."
  [ -z "$existing" ] || fail "$image exists. An image is never replaced."
}
refuse_a_name_in_use

# --no-cache: the security updates of the distribution are those of today, not those of an earlier build.
log "building $image with the engine $engine_version"
(
  cd "$source" && DOCKER_BUILDKIT=1 docker build --no-cache --platform linux/amd64 \
    --build-arg "BUILDER_DIGEST=$builder_digest" \
    --build-arg "RUNTIME_DIGEST=$runtime_digest" \
    --build-arg "UV_DIGEST=$uv_digest" \
    --label "org.opencontainers.image.revision=$commit" \
    --label "nonkyc.engine.commit=$engine_commit" \
    --label "nonkyc.engine.sha256=$engine_sha256" \
    --iidfile ../image.id .
) || fail "The image was not built."
image_id="$(cat "$work/image.id")"
[[ "$image_id" == sha256:* ]] && is_sha256 "${image_id#sha256:}" || fail "Docker gave no id for the image."

in_image() {  # program, its arguments
  docker run --rm --network none --pull never --entrypoint "$1" "$image_id" "${@:2}"
}
refuse_image() { fail "$* The image $image_id gets no name."; }

in_image python scripts/check_engine.py "$engine_version" || refuse_image "The engine in the image is not usable."
heads="$(in_image alembic heads)" || refuse_image "alembic does not run in the image."
[ -n "$heads" ] || refuse_image "alembic finds no revision in the image."
in_image cat vendor/ENGINE.json > "$work/ENGINE.json" || refuse_image "The image has no vendor/ENGINE.json."
labels="$(docker image inspect \
  --format '{{ index .Config.Labels "nonkyc.engine.commit" }} {{ index .Config.Labels "nonkyc.engine.sha256" }}' \
  "$image_id")" || refuse_image "Docker does not show the labels of the image."
[ "$labels" = "$(engine_record_field "$work/ENGINE.json" commit) $(engine_record_field "$work/ENGINE.json" sha256)" ] \
  || refuse_image "vendor/ENGINE.json in the image does not agree with the labels of the image."
[ "$(sha256_of "$work/ENGINE.json")" = "$(sha256_of "$source/vendor/ENGINE.json")" ] \
  || refuse_image "vendor/ENGINE.json in the image is not the file of the commit."

refuse_a_name_in_use  # the build took a while
docker tag "$image_id" "$image" || refuse_image "Docker did not give the name."
log "$image is ready: $image_id"

if [ -n "$save" ]; then
  # First into a file that only this run has, so that no other file in the folder is written over or removed.
  partial="$(mktemp -- "$save.XXXXXX")" || fail "$image is ready, but no file can be made beside '$save'."
  trap 'rm -rf -- "$work" "$partial"' EXIT
  chmod 644 "$partial"  # mktemp lets nobody but its owner read it
  docker save "$image" > "$partial" || fail "$image is ready, but it was not written to '$save'."
  saved_sha256="$(sha256_of "$partial")"
  printf '%s  %s\n' "$saved_sha256" "$(basename -- "$save")" > "$save.sha256"
  mv -- "$partial" "$save"
  log "written to '$save', SHA-256 $saved_sha256"
fi
