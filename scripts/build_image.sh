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
    [ ! -e "$path" ] || fail "'$path' exists and is not overwritten."
  done
fi
image="hummingbot-api-nonkyc:${commit:0:12}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
source="$work/source"
mkdir "$source"

# The archive: the bytes that were asked for, and made by Git from that commit. `git archive` writes the id into the first
# header of the tar file.
cp -- "$archive" "$work/archive" || fail "The archive cannot be read."
check_sha256 "$work/archive" "$archive_sha256" "The archive"
if gzip -t < "$work/archive" 2> /dev/null; then
  gzip -dc < "$work/archive" > "$work/source.tar"
else
  mv "$work/archive" "$work/source.tar"
fi
recorded="$(head -c 564 "$work/source.tar" | tail -c 52 | tr -d '\0')"
[ "$recorded" = "52 comment=$commit" ] || fail "The archive was not made by 'git archive' from the commit $commit."
tar -xf - -C "$source" < "$work/source.tar" || fail "The archive cannot be unpacked."

# The engine: the wheel, vendor/ENGINE.json and uv.lock of the commit have to agree.
for path in Dockerfile uv.lock vendor/ENGINE.json; do
  [ -f "$source/$path" ] || fail "The commit has no $path. scripts/set_engine.sh sets the engine."
done
engine_file="$(engine_record_field "$source/vendor/ENGINE.json" file)"
engine_sha256="$(engine_record_field "$source/vendor/ENGINE.json" sha256)"
engine_commit="$(engine_record_field "$source/vendor/ENGINE.json" commit)"
is_sha256 "$engine_sha256" && is_commit "$engine_commit" \
  || fail "vendor/ENGINE.json is not as scripts/set_engine.sh writes it."
engine_version="$(version_of_engine "$engine_file" "$engine_commit")"
check_locked_engine "$source/uv.lock" "$engine_version" "$engine_file" "$engine_sha256"
cp -- "$engine_wheel" "$source/vendor/$engine_file" || fail "The wheel of the engine cannot be read."
check_sha256 "$source/vendor/$engine_file" "$engine_sha256" "The wheel of the engine"

unpinned="$(awk 'toupper($1) == "FROM" && !/_DIGEST:\+@/' "$source/Dockerfile")"
[ -z "$unpinned" ] || fail "The Dockerfile of the commit takes an image without a digest: $unpinned"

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

refuse_a_name_in_use  # the build took a while
docker tag "$image_id" "$image" || refuse_image "Docker did not give the name."
log "$image is ready: $image_id"

if [ -n "$save" ]; then
  if ! docker save "$image" > "$save.partial"; then
    rm -f "$save.partial"
    fail "$image is ready, but it was not written to '$save'."
  fi
  saved_sha256="$(sha256_of "$save.partial")"
  printf '%s  %s\n' "$saved_sha256" "$(basename -- "$save")" > "$save.sha256"
  mv "$save.partial" "$save"
  log "written to '$save', SHA-256 $saved_sha256"
fi
