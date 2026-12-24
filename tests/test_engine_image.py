"""The image is built from the owner's engine (API-3.4): the Dockerfile, set_engine.sh, build_image.sh and check_engine.py.

The two shell scripts run for real, on throwaway files. Docker and uv are stand-ins on the search path: they write down every
call and do as little as the scripts need. What only the real programs can show is listed in upgrade/TEST_DISPOSITION.md.
"""
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path

import pytest

from test_migrations import _BASH
from test_packaging import REPO_ROOT, excluded_from_build, image_paths, read, runtime_stage

needs_bash = pytest.mark.skipif(_BASH is None, reason="a working bash is required to exercise the scripts")

API_COMMIT = "0123456789abcdef0123456789abcdef01234567"
ENGINE_COMMIT = "fedcba9876543210fedcba9876543210fedcba98"
OTHER_COMMIT = "9" * 40
VERSION = f"20261118+nonkyc.{ENGINE_COMMIT[:12]}"
WHEEL = f"hummingbot-{VERSION}-cp312-cp312-manylinux_2_36_x86_64.whl"  # Debian Bookworm, in the Dockerfile, has glibc 2.36
WHEEL_BYTES = b"the owner's engine\r\n\x00"
WHEEL_SHA256 = hashlib.sha256(WHEEL_BYTES).hexdigest()
IMAGE = "hummingbot-api-nonkyc:0123456789ab"
IMAGE_ID = "sha256:" + "7".zfill(64)
DIGESTS = {name: "sha256:" + digit * 64 for name, digit in (("builder", "a"), ("runtime", "b"), ("uv", "c"))}

# Both write down the call, one line each, with \037 after every argument. BREAK is the beginning of a word in the call that
# fails.
DOCKER = r"""#!/usr/bin/env bash
printf '%s\037' docker "$@" >> "$STAND_IN/calls"
echo >> "$STAND_IN/calls"
case " $*" in *" ${BREAK:-nothing breaks}"*) echo "the stand-in breaks here" >&2; exit 1 ;; esac
case "$1" in
  image)
    if [ "$2" = ls ]; then
      if [ -f "$STAND_IN/named" ]; then echo 0123456789ab; fi
    else
      answer="$4"
      for label in "$STAND_IN"/labels/*; do
        field="{{ index .Config.Labels \"${label##*/}\" }}"
        answer=${answer//"$field"/$(cat "$label")}
      done
      echo "${LABELS_OF_IMAGE:-$answer}"
    fi ;;
  build)
    [ "$DOCKER_BUILDKIT" = 1 ] || exit 1
    while [ $# -gt 1 ]; do
      case "$1" in
        --label) echo "${2#*=}" > "$STAND_IN/labels/${2%%=*}" ;;
        --iidfile) printf 'sha256:%064d' 7 > "$2" ;;
      esac
      shift
    done
    cp -R . "$STAND_IN/context"
    if [ -n "${NAMED_DURING_BUILD:-}" ]; then : > "$STAND_IN/named"; fi ;;
  run)
    shift
    while [ $# -gt 0 ]; do
      case "$1" in
        --rm) shift ;;
        --volume) folder="${2%:/project}"; shift 2 ;;
        --entrypoint) program="$2"; shift 2 ;;
        --*) shift 2 ;;
        *) break ;;
      esac
    done
    shift
    case "$program" in
      uv) cd "$folder" && exec uv "$@" ;;
      alembic) if [ -z "${NO_REVISION:-}" ]; then echo "0005_upstream_tables (head)"; fi ;;
      cat) cat "${RECORD_IN_IMAGE:-$STAND_IN/context/$1}" ;;
    esac ;;
  save) echo "the image $2" ;;
esac
"""
# Takes the wheel from the source entry in pyproject.toml, as uv does, and names what it finds there in the lock file.
UV = r"""#!/usr/bin/env bash
printf '%s\037' uv "$@" >> "$STAND_IN/calls"
echo >> "$STAND_IN/calls"
ls -A . vendor > "$STAND_IN/seen"
wheel="$(sed -n 's/^hummingbot = { path = "\(.*\)" }$/\1/p' pyproject.toml)"
version="${wheel#vendor/hummingbot-}"
sha256="$(sha256sum < "$wheel" | cut -d ' ' -f 1)"
sed -e "s|@WHEEL@|${wheel##*/}|" -e "s|@VERSION@|${version%%-*}|" -e "s|@SHA256@|${LOCKED_SHA256:-$sha256}|" \
  "$STAND_IN/new.lock" > uv.lock
"""
# A stand-in that bash passes over, for example in a folder that may not hold programs, would mean the real Docker.
RUN = r"""
for name in docker uv; do
  [ "$(command -v "$name")" -ef "$STAND_IN/bin/$name" ] || { echo "$name is not the stand-in" >&2; exit 99; }
done
exec "$BASH" "$@"
"""

OLD_LOCK = """version = 1
revision = 3

[[package]]
name = "gone"
version = "1.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "hummingbot"
version = "20261118"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "same"
version = "3.1"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "urllib3"
version = "1.26.20"
source = { registry = "https://pypi.org/simple" }
"""
NEW_LOCK = """version = 1
revision = 3

[[package]]
name = "alembic"
version = "1.18.0"
source = { registry = "https://pypi.org/simple" }
wheels = [
    { url = "https://packages.invalid/a.whl", hash = "sha256:1111111111111111111111111111111111111111111111111111111111111111" },
]

[[package]]
name = "hummingbot"
version = "@VERSION@"
source = { path = "vendor/@WHEEL@" }
dependencies = [
    { name = "urllib3" },
]
wheels = [
    { filename = "@WHEEL@", hash = "sha256:@SHA256@" },
]

[package.metadata]
requires-dist = [{ name = "urllib3", specifier = ">=2.8.0" }]

[[package]]
name = "same"
version = "3.1"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "urllib3"
version = "2.8.0"
source = { registry = "https://pypi.org/simple" }
"""
FROM_PYPI = ('source = { path = "vendor/@WHEEL@" }', 'source = { registry = "https://pypi.org/simple" }')


def record(file=WHEEL, sha256=WHEEL_SHA256, commit=ENGINE_COMMIT):
    """vendor/ENGINE.json. Both scripts are held to this one form: one writes it, the other reads it."""
    return json.dumps({"file": file, "sha256": sha256, "commit": commit}, indent=2) + "\n"


def write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content if isinstance(content, bytes) else content.encode("utf-8"))
    return path


def as_arguments(values):
    return [word for name, value in values.items() if value is not None for word in (f"--{name}", str(value))]


class Bench:
    """A folder with the stand-ins, and a search path that begins with them."""

    def __init__(self, folder):
        self.folder = folder
        self.stand_in = folder / "stand-in"
        self.temporary = folder / "temporary"
        self.temporary.mkdir()
        (self.stand_in / "labels").mkdir(parents=True)
        for name, body in (("docker", DOCKER), ("uv", UV)):
            write(self.stand_in / "bin" / name, body).chmod(0o755)
        write(self.stand_in / "run.sh", RUN)
        write(self.stand_in / "new.lock", NEW_LOCK)
        self.wheel = write(folder / "download" / WHEEL, WHEEL_BYTES)

    def run(self, script, arguments, **settings):
        env = {**os.environ, "STAND_IN": self.stand_in.as_posix(), "TMPDIR": self.temporary.as_posix(), **settings}
        env["PATH"] = os.pathsep.join([str(self.stand_in / "bin"), str(Path(_BASH).parent), env["PATH"]])
        proc = subprocess.run(
            [_BASH, (self.stand_in / "run.sh").as_posix(), script.as_posix(), *arguments],
            cwd=self.folder, env=env, capture_output=True, encoding="utf-8", timeout=120)
        assert proc.returncode != 99, proc.stderr
        assert list(self.temporary.iterdir()) == []  # cleaned up, however it ended
        return proc

    def calls(self):
        log = self.stand_in / "calls"
        lines = log.read_text(encoding="utf-8").split("\n") if log.exists() else []
        return [line.split("\x1f")[:-1] for line in lines if line]


@pytest.fixture
def bench(tmp_path):
    return Bench(tmp_path)


# --- The Dockerfile and what surrounds it ---------------------------------------------------------------------------------


def instructions(dockerfile):
    lines = [line for line in dockerfile.splitlines() if line.strip() and not line.startswith("#")]
    return re.sub(r"\\\n\s*", "", "\n".join(lines)).split("\n")


def test_the_engine_is_in_the_builder_stage_before_the_install():
    steps = instructions(read("Dockerfile"))
    builder = next(index for index, step in enumerate(steps) if step.startswith("FROM ") and step.endswith(" AS builder"))
    install = steps.index("RUN uv sync --locked --no-dev")
    assert builder < steps.index("COPY pyproject.toml uv.lock .python-version .") < install
    assert builder < steps.index("COPY vendor ./vendor") < install
    assert not any(step.startswith("FROM ") for step in steps[builder + 1:install])


def test_the_runtime_stage_has_the_engine_record_and_no_wheel():
    dockerfile = read("Dockerfile")
    assert image_paths(Path("vendor/ENGINE.json"), dockerfile) == {"/hummingbot-api/vendor/ENGINE.json"}
    assert image_paths(Path("vendor") / WHEEL, dockerfile) == set()


def test_the_wheel_reaches_docker_and_not_git():
    for name in (WHEEL, "ENGINE.json"):
        assert not excluded_from_build(Path("vendor") / name, read(".dockerignore"))
    ignored = set(read(".gitignore").splitlines())
    assert "*.whl" in ignored
    assert not ignored & {"vendor", "vendor/", "/vendor", "/vendor/", "*.json"}


def test_every_base_image_takes_a_digest_of_its_own():
    steps = instructions(read("Dockerfile"))
    pinned = re.compile(r"FROM \S+:\S+?\$\{(\w+)_DIGEST:\+@\$\1_DIGEST\}(?: AS \w+)?")
    names = [pinned.fullmatch(step).group(1) for step in steps if step.startswith("FROM ")]
    assert names == ["UV", "BUILDER", "RUNTIME"]
    assert steps[:3] == [f'ARG {name}_DIGEST=""' for name in names]  # an argument of a FROM line stands before the first


def test_the_runtime_stage_installs_the_pending_updates_of_the_distribution():
    update, = [step for step in instructions("\n".join(runtime_stage(read("Dockerfile")))) if "apt-get" in step]
    assert update.index("apt-get update") < update.index("apt-get upgrade -y") < update.index("apt-get install")


def test_only_the_steps_that_download_packages_have_a_network():
    steps = [step for step in instructions(read("Dockerfile")) if step.startswith("RUN ")]
    without = [step for step in steps if "apt-get" not in step and "uv sync" not in step]
    assert len(without) < len(steps)
    assert all(step.startswith("RUN --network=none ") for step in without)


def test_an_engine_that_caps_urllib3_cannot_be_locked():
    assert "urllib3>=2.8.0,<3" in tomllib.loads(read("pyproject.toml"))["project"]["dependencies"]


# --- scripts/set_engine.sh ------------------------------------------------------------------------------------------------

ENGINE_LINES = ("environments = ", "hummingbot = ")


@pytest.fixture
def checkout(tmp_path):
    """The files of this repository that the script reads, before an engine was set, and one that it has no business with."""
    root = tmp_path / "checkout"
    for name in ("Dockerfile", ".python-version", "vendor/README.md", "scripts/engine_common.sh", "scripts/set_engine.sh"):
        write(root / name, read(name))
    write(root / "pyproject.toml",
          "".join(f"{line}\n" for line in read("pyproject.toml").splitlines() if not line.startswith(ENGINE_LINES)))
    write(root / "uv.lock", OLD_LOCK)
    write(root / "private.txt", "not for uv")
    return root


def snapshot(root):
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in root.rglob("*") if path.is_file()}


def change(path, old, new):
    text = path.read_text(encoding="utf-8")
    assert old in text
    write(path, text.replace(old, new))


@pytest.fixture
def set_engine(bench, checkout):
    def _set_engine(extra=(), settings=None, **changed):
        values = {"wheel": bench.wheel.as_posix(), "sha256": WHEEL_SHA256, "commit": ENGINE_COMMIT, **changed}
        return bench.run(checkout / "scripts" / "set_engine.sh", [*as_arguments(values), *extra], **(settings or {}))

    return _set_engine


@needs_bash
class TestSetEngine:

    def test_it_writes_the_source_the_record_and_the_lock_and_nothing_else(self, bench, checkout, set_engine):
        before = snapshot(checkout)
        proc = set_engine()
        assert proc.returncode == 0, proc.stderr
        after = snapshot(checkout)

        assert {name for name in after if after[name] != before.get(name)} == {
            "pyproject.toml", "uv.lock", "vendor/ENGINE.json", f"vendor/{WHEEL}"}
        assert set(before) <= set(after)
        assert after[f"vendor/{WHEEL}"] == WHEEL_BYTES
        assert after["vendor/ENGINE.json"].decode() == record()

        uv = tomllib.loads(after["pyproject.toml"].decode())["tool"]["uv"]
        assert uv == {
            "package": False,
            "environments": ["sys_platform == 'linux' and platform_machine == 'x86_64'"],
            "sources": {"hummingbot": {"path": f"vendor/{WHEEL}"}},
        }
        lines = after["pyproject.toml"].decode().split("\n")
        assert [line for line in lines if not line.startswith(ENGINE_LINES)] == before["pyproject.toml"].decode().split("\n")

        engine, = [package for package in tomllib.loads(after["uv.lock"].decode())["package"] if package["name"] == "hummingbot"]
        assert (engine["version"], engine["wheels"][0]["hash"]) == (VERSION, f"sha256:{WHEEL_SHA256}")

    def test_uv_runs_in_a_container_that_sees_copies_of_four_files(self, bench, checkout, set_engine):
        assert set_engine().returncode == 0
        run, lock = bench.calls()
        mounted = run.pop(4)
        version = re.search(r"astral-sh/uv:([\d.]+)", read("Dockerfile")).group(1)
        assert run == [
            "docker", "run", "--rm", "--volume", "--workdir", "/project", "--env", "UV_PYTHON_PREFERENCE=only-system",
            "--entrypoint", "uv", f"ghcr.io/astral-sh/uv:{version}-python3.12-bookworm-slim", "lock"]
        assert lock == ["uv", "lock"]
        assert mounted.endswith(":/project")
        assert Path(mounted.removesuffix(":/project")).parent.parent.resolve() == bench.temporary.resolve()
        assert set((bench.stand_in / "seen").read_text(encoding="utf-8").split()) == {
            ".:", ".python-version", "pyproject.toml", "uv.lock", "vendor", "vendor:", WHEEL}

    def test_it_prints_every_package_with_another_version(self, set_engine):
        assert [line for line in set_engine().stdout.splitlines() if " -> " in line] == [
            "  alembic: not there -> 1.18.0",
            "  gone: 1.0 -> not there",
            f"  hummingbot: 20261118 -> {VERSION}",
            "  urllib3: 1.26.20 -> 2.8.0",
        ]

    def test_a_package_that_is_locked_twice_is_compared_with_both_versions(self, bench, set_engine):
        change(bench.stand_in / "new.lock", 'name = "same"\nversion = "3.1"\n',
               'name = "same"\nversion = "3.1"\n\n[[package]]\nname = "same"\nversion = "4.0"\n')
        assert "  same: 3.1 -> 3.1, 4.0" in set_engine().stdout.splitlines()

    @pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
    def test_a_second_run_gives_the_same_files(self, checkout, set_engine, newline):
        """Also from a checkout of Git for Windows, and with the wheel that is in its place already."""
        for name in ("Dockerfile", ".python-version", "pyproject.toml", "uv.lock"):
            write(checkout / name, (checkout / name).read_text(encoding="utf-8").replace("\n", newline))
        first_run = set_engine(sha256=WHEEL_SHA256.upper())  # as PowerShell prints it
        assert first_run.returncode == 0, first_run.stderr
        first = snapshot(checkout)
        assert b"\r" not in first["pyproject.toml"]

        second_run = set_engine(wheel=(checkout / "vendor" / WHEEL).as_posix())
        assert second_run.returncode == 0, second_run.stderr
        assert snapshot(checkout) == first
        assert " -> " not in second_run.stdout

    def test_another_engine_takes_the_place_of_the_one_before(self, checkout, set_engine):
        change(checkout / "pyproject.toml", "\n[tool.uv.sources]\n",
               'environments = ["sys_platform == \'win32\'"]\n\n[tool.uv.sources]\n'
               'hummingbot = { path = "vendor/before.whl" }\n\nother = { path = "vendor/other.whl" }\n')
        proc = set_engine()
        assert proc.returncode == 0, proc.stderr
        uv = tomllib.loads((checkout / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["uv"]
        assert uv["environments"] == ["sys_platform == 'linux' and platform_machine == 'x86_64'"]
        assert uv["sources"] == {"hummingbot": {"path": f"vendor/{WHEEL}"}, "other": {"path": "vendor/other.whl"}}

    @pytest.mark.parametrize("changed, extra, message", [
        ({"wheel": None}, (), "--wheel is missing"),
        ({"sha256": None}, (), "--sha256 is missing"),
        ({"commit": None}, (), "--commit is missing"),
        ({}, ("--force",), "Unknown argument '--force'"),
        ({}, ("stray",), "Unknown argument 'stray'"),
        ({}, ("--commit",), "--commit needs a value"),
        ({"commit": ENGINE_COMMIT[:12]}, (), "--commit must be the full id"),
        ({"commit": OTHER_COMMIT}, (), f"was not built from the commit {OTHER_COMMIT}"),
        ({"sha256": WHEEL_SHA256[:-1]}, (), "--sha256 must be"),
        ({"sha256": "0" * 64}, (), f"The wheel has the SHA-256 {WHEEL_SHA256}"),
        ({"wheel": f"nowhere/{WHEEL}"}, (), "The wheel cannot be read"),
    ])
    def test_it_refuses_before_uv_runs(self, bench, checkout, set_engine, changed, extra, message):
        before = snapshot(checkout)
        proc = set_engine(extra, **changed)
        assert proc.returncode != 0
        assert message in proc.stderr
        assert bench.calls() == []
        assert snapshot(checkout) == before

    @pytest.mark.parametrize("name", [
        "hummingbot-20261118-cp312-cp312-manylinux_2_39_x86_64.whl",  # the one on PyPI
        f"hummingbot-{VERSION}.dirty-cp312-cp312-manylinux_2_36_x86_64.whl",
        f"hummingbot-20261118+nonkyc.{ENGINE_COMMIT[:6]}-cp312-cp312-manylinux_2_36_x86_64.whl",
        f"hummingbot-20261118+other.{ENGINE_COMMIT[:12]}-cp312-cp312-manylinux_2_36_x86_64.whl",
        f"hummingbot-{VERSION}-cp312-cp312-win_amd64.whl",
        f"hummingbot-{VERSION}-cp312-cp312-manylinux_2_36_aarch64.whl",
        f"other-{VERSION}-cp312-cp312-manylinux_2_36_x86_64.whl",
    ])
    def test_it_refuses_a_file_that_is_not_the_engine_for_the_image(self, bench, checkout, set_engine, name):
        before = snapshot(checkout)
        proc = set_engine(wheel=write(bench.folder / "download" / name, WHEEL_BYTES).as_posix())
        assert proc.returncode != 0
        assert f"'{name}' is not the owner's engine" in proc.stderr
        assert bench.calls() == []
        assert snapshot(checkout) == before

    @pytest.mark.parametrize("old, new", [
        ("[tool.uv.sources]\n", "[tool.uv.other]\n"),
        ("[tool.uv.sources]\n", "[tool.uv.sources]\nhummingbot = {\n  path = 'x' }\n"),
        ("package = false\n", "package = false\nenvironments = [\n  'x',\n]\n"),
    ], ids=["no_section", "source_on_two_lines", "environments_on_three_lines"])
    def test_it_refuses_a_pyproject_that_it_cannot_edit(self, bench, checkout, set_engine, old, new):
        change(checkout / "pyproject.toml", old, new)
        before = snapshot(checkout)
        proc = set_engine()
        assert proc.returncode != 0
        assert "pyproject.toml must have the section [tool.uv" in proc.stderr
        assert bench.calls() == []
        assert snapshot(checkout) == before

    @pytest.mark.parametrize("settings, replaced, message", [
        ({"BREAK": "run"}, None, "uv made no lock file"),
        ({"LOCKED_SHA256": "0" * 64}, None, "does not name the engine"),
        ({}, FROM_PYPI, "does not name the engine"),
        ({}, ("@VERSION@", "20261118"), "does not name the engine"),
        ({}, ("    { filename", "    # { filename"), "does not name the engine"),
        ({}, ('filename = "@WHEEL@"', 'filename = "other.whl"'), "does not name the engine"),
    ], ids=["uv_fails", "another_file", "from_pypi", "another_version", "only_a_comment", "another_file_name"])
    def test_a_lock_file_that_does_not_name_the_wheel_changes_nothing(
            self, bench, checkout, set_engine, settings, replaced, message):
        if replaced:
            change(bench.stand_in / "new.lock", *replaced)
        before = snapshot(checkout)
        proc = set_engine(settings=settings)
        assert proc.returncode != 0
        assert message in proc.stderr
        assert snapshot(checkout) == before


# --- scripts/build_image.sh -----------------------------------------------------------------------------------------------

LOCK = NEW_LOCK.replace("@VERSION@", VERSION).replace("@WHEEL@", WHEEL).replace("@SHA256@", WHEEL_SHA256)
LABELS = '{{ index .Config.Labels "nonkyc.engine.commit" }} {{ index .Config.Labels "nonkyc.engine.sha256" }}'
LOOK_UP = ["docker", "image", "ls", "--quiet", IMAGE]
BUILD = [
    "docker", "build", "--no-cache", "--platform", "linux/amd64",
    "--build-arg", f"BUILDER_DIGEST={DIGESTS['builder']}",
    "--build-arg", f"RUNTIME_DIGEST={DIGESTS['runtime']}",
    "--build-arg", f"UV_DIGEST={DIGESTS['uv']}",
    "--label", f"org.opencontainers.image.revision={API_COMMIT}",
    "--label", f"nonkyc.engine.commit={ENGINE_COMMIT}",
    "--label", f"nonkyc.engine.sha256={WHEEL_SHA256}",
    "--iidfile", "../image.id", ".",
]


def in_image(program, *arguments):
    return ["docker", "run", "--rm", "--network", "none", "--pull", "never", "--entrypoint", program, IMAGE_ID, *arguments]


CHECKS = [
    in_image("python", "scripts/check_engine.py", VERSION),
    in_image("alembic", "heads"),
    in_image("cat", "vendor/ENGINE.json"),
    ["docker", "image", "inspect", "--format", LABELS, IMAGE_ID],
]
TAG = ["docker", "tag", IMAGE_ID, IMAGE]


def git_archive(path, files, commit, mode="w", links=None):
    """A tar file as `git archive` writes it: the id of the commit is a comment in the global header."""
    with tarfile.open(path, mode, format=tarfile.PAX_FORMAT, pax_headers={"comment": commit} if commit else {}) as archive:
        for name, text in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(text.encode("utf-8"))
            archive.addfile(member, io.BytesIO(text.encode("utf-8")))
        for name, (kind, target) in (links or {}).items():
            member = tarfile.TarInfo(name)
            member.type, member.linkname = kind, target
            archive.addfile(member)
    return path


@pytest.fixture
def build(bench):
    def _build(files=None, extra=(), settings=None, archived=API_COMMIT, mode="w", links=None, **changed):
        content = {"Dockerfile": read("Dockerfile"), "main.py": "of the commit\n", "uv.lock": LOCK,
                   "vendor/ENGINE.json": record(), **(files or {})}
        archive = git_archive(bench.folder / "api.tar", {name: text for name, text in content.items() if text is not None},
                              archived, mode, links)
        values = {
            "commit": API_COMMIT, "archive": archive.as_posix(),
            "archive-sha256": hashlib.sha256(archive.read_bytes()).hexdigest(), "engine-wheel": bench.wheel.as_posix(),
            **{f"{name}-digest": digest for name, digest in DIGESTS.items()},
            **{name.replace("_", "-"): value for name, value in changed.items()},
        }
        return bench.run(REPO_ROOT / "scripts" / "build_image.sh", [*as_arguments(values), *extra], **(settings or {}))

    return _build


@needs_bash
class TestBuildImage:

    def test_the_image_is_built_then_checked_and_only_then_named(self, bench, build):
        """The whole list of calls: no pull, no push, nothing stopped or removed, no other name."""
        proc = build()
        assert proc.returncode == 0, proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS, LOOK_UP, TAG]
        context = snapshot(bench.stand_in / "context")
        assert context[f"vendor/{WHEEL}"] == WHEEL_BYTES
        assert context["main.py"] == b"of the commit\n"

    @pytest.mark.parametrize("newline, mode", [("\n", "w:gz"), ("\r\n", "w")], ids=["gzip", "crlf"])
    def test_it_takes_the_other_forms_that_git_archive_writes(self, bench, build, newline, mode):
        """`--format=tar.gz`, and the line ends of a Git for Windows that converts them."""
        files = {"uv.lock": LOCK.replace("\n", newline), "vendor/ENGINE.json": record().replace("\n", newline)}
        proc = build(files, mode=mode)
        assert proc.returncode == 0, proc.stderr
        assert bench.calls()[-1] == TAG

    @pytest.mark.parametrize("name", [
        "commit", "archive", "archive-sha256", "engine-wheel", "builder-digest", "runtime-digest", "uv-digest"])
    def test_it_refuses_without_an_argument(self, bench, build, name):
        proc = build(**{name: None})
        assert proc.returncode != 0
        assert f"--{name} is missing" in proc.stderr
        assert bench.calls() == []

    @pytest.mark.parametrize("changed, message", [
        ({"extra": ("--latest",)}, "Unknown argument '--latest'"),
        ({"extra": ("--save",)}, "--save needs a value"),
        ({"commit": API_COMMIT[:12]}, "--commit must be the full id"),
        ({"commit": API_COMMIT.upper()}, "--commit must be the full id"),
        ({"commit": OTHER_COMMIT}, f"was not made by 'git archive' from the commit {OTHER_COMMIT}"),
        ({"archived": None}, "was not made by 'git archive'"),
        # The same text at the same place, but in the first file of an archive that has no global header.
        ({"archived": None, "files": {"Dockerfile": f"52 comment={API_COMMIT}\n" + read("Dockerfile")}},
         "was not made by 'git archive'"),
        ({"archive": "nowhere.tar"}, "The archive cannot be read"),
        ({"archive_sha256": "0" * 63}, "--archive-sha256 must be"),
        ({"archive_sha256": "0" * 64}, "The archive has the SHA-256"),
        ({"builder_digest": "3.12-slim-bookworm"}, "--builder-digest must be"),
        ({"runtime_digest": "a" * 64}, "--runtime-digest must be"),
        ({"uv_digest": "sha256:"}, "--uv-digest must be"),
        ({"engine_wheel": "nowhere.whl"}, "The wheel of the engine cannot be read"),
        ({"engine_wheel": "api.tar"}, f"not {WHEEL_SHA256}"),
        ({"save": "nowhere/image.tar"}, "The folder of --save does not exist"),
    ])
    def test_it_refuses_an_argument_that_does_not_fit(self, bench, build, changed, message):
        proc = build(**changed)
        assert proc.returncode != 0
        assert message in proc.stderr
        assert bench.calls() == []

    @pytest.mark.parametrize("files, message", [
        ({"Dockerfile": None}, "The commit has no Dockerfile"),
        ({"uv.lock": None}, "The commit has no uv.lock"),
        ({"vendor/ENGINE.json": None}, "The commit has no vendor/ENGINE.json"),
        ({"vendor/ENGINE.json": "{}\n"}, "is not as scripts/set_engine.sh writes it"),
        ({"vendor/ENGINE.json": record().removesuffix("}\n")}, "is not as scripts/set_engine.sh writes it"),
        # No JSON: a control character inside a value. The first is no line end, and bash drops the second from a variable.
        ({"vendor/ENGINE.json": record().replace("hummingbot-", "hummingbot\r-")}, "is not as scripts/set_engine.sh writes it"),
        ({"vendor/ENGINE.json": record().replace(f'{ENGINE_COMMIT}"', f'{ENGINE_COMMIT}\r"').replace("\n", "\r\n")},
         "is not as scripts/set_engine.sh writes it"),
        ({"vendor/ENGINE.json": record().replace(WHEEL_SHA256, f"{WHEEL_SHA256[:9]}\0{WHEEL_SHA256[9:]}")},
         "is not as scripts/set_engine.sh writes it"),
        ({"vendor/ENGINE.json": record(commit=OTHER_COMMIT)}, "was not built from the commit"),
        ({"vendor/ENGINE.json": record(file="../../" + WHEEL)}, "is not the owner's engine"),
        ({"vendor/ENGINE.json": record(sha256="0" * 64)}, "uv.lock does not name the engine"),
        ({"uv.lock": LOCK.replace(WHEEL_SHA256, "0" * 64)}, "uv.lock does not name the engine"),
        ({"uv.lock": OLD_LOCK}, "uv.lock does not name the engine"),
        ({"uv.lock": LOCK.replace('" },\n]\n\n[package.metadata]', f'" }},\n    {{ hash = "sha256:{"0" * 64}" }},\n]\n\n[x]')},
         "uv.lock does not name the engine"),
        ({"uv.lock": LOCK.replace("    { filename", "    # { filename")}, "uv.lock does not name the engine"),
        ({"uv.lock": LOCK.replace(f'filename = "{WHEEL}"', 'filename = "other.whl"')}, "uv.lock does not name the engine"),
        ({"Dockerfile": read("Dockerfile") + "\nFROM python:3.12\n"}, "without a digest: FROM python:3.12"),
        ({"Dockerfile": 'ARG _DIGEST=""\n' + read("Dockerfile") + "\nFROM python:3.12${_DIGEST:+@$_DIGEST}\n"},
         "without a digest: it has 4 FROM lines"),
    ], ids=["no_dockerfile", "no_lock", "no_record", "empty_record", "truncated_record", "return_in_the_file_name",
            "return_in_the_commit", "zero_byte_in_the_sha256", "record_of_another_commit",
            "record_with_a_path", "record_of_another_file", "lock_of_another_file", "lock_from_pypi", "lock_with_a_second_file",
            "lock_with_the_wheel_in_a_comment", "lock_with_another_file_name", "unpinned_image", "fourth_image"])
    def test_it_refuses_a_commit_whose_engine_does_not_fit(self, bench, build, files, message):
        proc = build(files)
        assert proc.returncode != 0
        assert message in proc.stderr
        assert bench.calls() == []

    @pytest.mark.parametrize("old, new, refused", [
        ("COPY --from=uv ", "COPY --from=ghcr.io/astral-sh/uv:0.9.28 ", "COPY --from=ghcr.io/astral-sh/uv:0.9.28 /uv"),
        ("RUN uv sync", "RUN --mount=type=bind,from=python:3.12,target=/x uv sync", "RUN --mount=type=bind,from=python:3.12"),
        ('ARG RUNTIME_DIGEST=""\n', "", "FROM python:3.12-slim-bookworm${RUNTIME_DIGEST"),
        ("${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}", "${OTHER_DIGEST:+@$OTHER_DIGEST}",
         "FROM python:3.12-slim-bookworm${OTHER_DIGEST"),
        ("${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}", "${BUILDER_DIGEST:+@$BUILDER_DIGEST}",
         "FROM python:3.12-slim-bookworm${BUILDER_DIGEST"),
        # The line ends as it should, but for Docker the end is text inside `${X:+...}`, and X is not set: python:3.12 alone.
        ("FROM python:3.12-slim-bookworm${RUNTIME_DIGEST:", "FROM python:3.12${X:+\\${RUNTIME_DIGEST:",
         "FROM python:3.12${X:+\\${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}"),
        ("FROM python:3.12-slim-bookworm${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}\n", "", "it has 2 FROM lines"),
        ('ARG UV_DIGEST=""\n', '# syntax=docker/dockerfile:1\nARG UV_DIGEST=""\n', "# syntax=docker/dockerfile:1"),
        ('ARG UV_DIGEST=""\n', '//syntax=docker/dockerfile:1\nARG UV_DIGEST=""\n', "//syntax=docker/dockerfile:1"),
        # One instruction on more than one line, as Docker joins them.
        ("COPY --from=uv ", "COPY --from\\\n=python:3.12 ", "COPY --from=python:3.12 /uv"),
        ("COPY --from=uv ", "COPY --fr\\ \t\r\n  # a comment\r\n\r\nom=python:3.12 ", "COPY --from=python:3.12 /uv"),
        ("COPY --from=uv ", "COPY --from=uv\\\n:latest ", "COPY --from=uv:latest /uv"),
        ("COPY --from=uv ", "# a comment \\\nCOPY --from=python:3.12 ", "COPY --from=python:3.12 /uv"),
        ("FROM python:3.12-slim-bookworm${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}", "FROM \\\npython:3.12", "FROM python:3.12"),
        ('ARG UV_DIGEST=""\n', '# Escape = `\nARG UV_DIGEST=""\n', "# Escape = `"),
        # The other ways to write a word that Docker reads as `from=`.
        ("COPY --from=uv ", 'COPY --fr"om"=python:3.12 ', 'COPY --fr"om"=python:3.12 /uv'),
        ("COPY --from=uv ", "COPY --fr\\om=python:3.12 ", "COPY --fr\\om=python:3.12 /uv"),
        # Lines that are no instructions, and an instruction behind the mark that Docker skips at the start of the file.
        ("RUN uv sync", "RUN <<END\nFROM x AS python\nEND\nRUN uv sync", "RUN <<END"),
        ("# The images this build starts from.",
         "\N{ZERO WIDTH NO-BREAK SPACE}FROM python:3.12\n# The images this build starts from.",
         "\N{ZERO WIDTH NO-BREAK SPACE}FROM python:3.12"),
        # Docker skips these lines as comments, because it takes the first character for a space, and joins the other two.
        ("COPY --from=uv ", "COPY --from\\\n\f# a comment \\\n=python:3.12 ", "\f# a comment \\"),
        ("COPY --from=uv ", "COPY --from\\\n\N{NO-BREAK SPACE}# a comment \\\n=python:3.12 ",
         "\N{NO-BREAK SPACE}# a comment \\"),
    ], ids=["uv_from_a_tag", "mount_from_a_tag", "undeclared", "unknown_digest", "digest_of_another_image",
            "digest_inside_a_condition", "unused_digest", "syntax_line", "syntax_line_with_slashes",
            "continued_before_the_sign", "continued_past_a_comment", "continued_in_the_name",
            "comment_with_a_backslash", "continued_from_line", "escape_line", "quotes", "backslash",
            "text_after_the_line", "byte_order_mark", "comment_after_a_form_feed", "comment_after_a_no_break_space"])
    def test_it_refuses_a_dockerfile_that_goes_past_the_digests(self, bench, build, old, new, refused):
        dockerfile = read("Dockerfile")
        assert dockerfile.count(old) == 1
        proc = build({"Dockerfile": dockerfile.replace(old, new)})
        assert proc.returncode != 0
        assert f"without a digest: {refused}" in proc.stderr
        assert bench.calls() == []

    def test_a_dockerfile_that_only_looks_different_is_built(self, bench, build):
        """The same instructions for Docker: a stage named on the next line, quotes, and a last line without its end."""
        dockerfile = read("Dockerfile")
        for old, new in (("COPY --from=uv ", 'COPY \\\n  # a comment\n  --from="uv" '), ("FROM python", "from python")):
            assert old in dockerfile
            dockerfile = dockerfile.replace(old, new)
        proc = build({"Dockerfile": dockerfile.rstrip("\n") + " \\"})
        assert proc.returncode == 0, proc.stderr
        assert bench.calls()[-1] == TAG

    @pytest.mark.parametrize("name, kind", [
        (f"vendor/{WHEEL}", tarfile.SYMTYPE), (f"vendor/{WHEEL}", tarfile.LNKTYPE), ("vendor", tarfile.SYMTYPE),
        ("pipe", tarfile.FIFOTYPE),
    ], ids=["wheel", "wheel_as_hard_link", "folder", "pipe"])
    def test_it_does_not_unpack_an_archive_with_a_link(self, bench, build, name, kind):
        """The wheel is copied into the unpacked archive. Through a link it would be written over a file outside."""
        outside = bench.folder / "outside"
        write(outside / WHEEL, "not of this build")
        write(outside / "ENGINE.json", record())
        before = snapshot(outside)
        files = {"vendor/ENGINE.json": None} if name == "vendor" else {}
        proc = build(files, links={name: (kind, (outside if name == "vendor" else outside / WHEEL).as_posix())})
        assert snapshot(outside) == before
        assert proc.returncode != 0
        assert "The archive has a link or a special file" in proc.stderr
        assert bench.calls() == []

    def test_it_stops_when_the_name_exists(self, bench, build):
        write(bench.stand_in / "named", "")
        proc = build()
        assert proc.returncode != 0
        assert f"{IMAGE} exists" in proc.stderr
        assert bench.calls() == [LOOK_UP]

    def test_no_answer_about_the_name_is_not_a_free_name(self, bench, build):
        proc = build(settings={"BREAK": "image ls"})
        assert proc.returncode != 0
        assert "Docker does not say whether" in proc.stderr
        assert bench.calls() == [LOOK_UP]

    def test_a_name_that_came_up_during_the_build_is_not_moved(self, bench, build):
        proc = build(settings={"NAMED_DURING_BUILD": "yes"})
        assert proc.returncode != 0
        assert f"{IMAGE} exists" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS, LOOK_UP]

    def test_a_failed_build_is_the_end(self, bench, build):
        proc = build(settings={"BREAK": "build"})
        assert proc.returncode != 0
        assert "The image was not built" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD]

    @pytest.mark.parametrize("settings, done, message", [
        ({"BREAK": "python"}, 1, "The engine in the image is not usable"),
        ({"BREAK": "alembic"}, 2, "alembic does not run in the image"),
        ({"NO_REVISION": "yes"}, 2, "alembic finds no revision"),
        ({"BREAK": "cat"}, 3, "The image has no vendor/ENGINE.json"),
        ({"BREAK": "image inspect"}, 4, "Docker does not show the labels"),
    ], ids=["engine", "alembic", "no_revision", "no_record", "no_labels"])
    def test_an_image_that_fails_a_check_gets_no_name(self, bench, build, settings, done, message):
        proc = build(settings=settings)
        assert proc.returncode != 0
        assert message in proc.stderr
        assert f"The image {IMAGE_ID} gets no name" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS[:done]]

    @pytest.mark.parametrize("other", [{"commit": OTHER_COMMIT}, {"sha256": "0" * 64}], ids=["commit", "sha256"])
    def test_an_image_with_the_record_of_another_engine_gets_no_name(self, bench, build, other):
        path = write(bench.folder / "other.json", record(**other))
        proc = build(settings={"RECORD_IN_IMAGE": path.as_posix()})
        assert proc.returncode != 0
        assert "does not agree with the labels" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS]

    @pytest.mark.parametrize("labels", [
        f"{OTHER_COMMIT} {WHEEL_SHA256}", f"{ENGINE_COMMIT} {'0' * 64}", f" {WHEEL_SHA256}", f"{ENGINE_COMMIT} ", " ",
    ], ids=["another_commit", "another_sha256", "no_commit", "no_sha256", "no_labels"])
    def test_an_image_with_other_labels_than_its_record_gets_no_name(self, bench, build, labels):
        """The record in the image is the right one, and Docker answers, but with labels that this build did not give."""
        proc = build(settings={"LABELS_OF_IMAGE": labels})
        assert proc.returncode != 0
        assert "does not agree with the labels" in proc.stderr
        assert f"The image {IMAGE_ID} gets no name" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS]

    def test_an_image_with_a_truncated_record_gets_no_name(self, bench, build):
        path = write(bench.folder / "truncated.json", record().removesuffix("}\n"))
        proc = build(settings={"RECORD_IN_IMAGE": path.as_posix()})
        assert proc.returncode != 0
        assert "is not the file of the commit" in proc.stderr
        assert bench.calls() == [LOOK_UP, BUILD, *CHECKS]

    def test_save_writes_the_image_and_its_checksum(self, bench, build):
        (bench.folder / "out").mkdir()
        proc = build(save="out/image.tar")
        assert proc.returncode == 0, proc.stderr
        assert bench.calls()[-2:] == [TAG, ["docker", "save", IMAGE]]
        saved = f"the image {IMAGE}\n".encode()
        assert snapshot(bench.folder / "out") == {
            "image.tar": saved, "image.tar.sha256": f"{hashlib.sha256(saved).hexdigest()}  image.tar\n".encode()}

    @pytest.mark.parametrize("name", ["image.tar", "image.tar.sha256"])
    def test_save_overwrites_nothing(self, bench, build, name):
        write(bench.folder / "out" / name, "an older one")
        proc = build(save="out/image.tar")
        assert proc.returncode != 0
        assert "is not overwritten" in proc.stderr
        assert bench.calls() == []
        assert snapshot(bench.folder / "out") == {name: b"an older one"}

    def test_a_failed_save_leaves_no_file_and_is_not_a_success(self, bench, build):
        (bench.folder / "out").mkdir()
        proc = build(save="out/image.tar", settings={"BREAK": "save"})
        assert proc.returncode != 0
        assert f"{IMAGE} is ready, but it was not written" in proc.stderr
        assert snapshot(bench.folder / "out") == {}

    @pytest.mark.parametrize("settings, written", [({}, {"image.tar", "image.tar.sha256"}), ({"BREAK": "save"}, set())],
                             ids=["saved", "failed"])
    def test_save_leaves_the_other_files_of_the_folder_alone(self, bench, build, settings, written):
        write(bench.folder / "out" / "image.tar.partial", "of something else")
        proc = build(save="out/image.tar", settings=settings)
        assert (proc.returncode == 0) == bool(written)
        after = snapshot(bench.folder / "out")
        assert after.pop("image.tar.partial") == b"of something else"
        assert set(after) == written


# --- scripts/check_engine.py, with the owner's engine that these tests run on ---------------------------------------------


@pytest.fixture
def check_engine(monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))  # the script puts a folder on it
    spec = importlib.util.spec_from_file_location("check_engine", REPO_ROOT / "scripts" / "check_engine.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "version", {"hummingbot": VERSION}.__getitem__)  # the engine here may have another one
    return module


class TestCheckEngine:

    def test_the_connector_and_the_compiled_modules_load(self, check_engine, capsys):
        check_engine.main(VERSION)
        assert f"hummingbot {VERSION}: the NonKYC connector loads" in capsys.readouterr().out
        assert "hummingbot.connector.exchange.nonkyc.nonkyc_exchange" in sys.modules

    def test_another_version_is_refused(self, check_engine):
        with pytest.raises(SystemExit, match=re.escape(f"The engine is hummingbot {VERSION}, not 20261118.")):
            check_engine.main("20261118")

    def test_an_engine_without_the_connector_is_refused(self, check_engine, monkeypatch):
        monkeypatch.setattr(check_engine, "CONNECTOR", "hummingbot.connector.exchange.not_there")
        with pytest.raises(ModuleNotFoundError):
            check_engine.main(VERSION)

    def test_a_connector_without_the_class_that_the_api_asks_for_is_refused(self, check_engine, monkeypatch):
        """Every module is there and the compiled ones load, but main.py would refuse this engine at its start."""
        assert check_engine.load_connector()
        monkeypatch.delattr(sys.modules[f"{check_engine.CONNECTOR}.nonkyc_exchange"], "NonkycExchange")
        with pytest.raises(RuntimeError, match="NonkycExchange could not be imported"):
            check_engine.main(VERSION)

    def test_as_a_script_it_finds_the_modules_of_the_api(self, tmp_path):
        """Python puts scripts/ on the path then, and not the folder above it. Without its argument the script ends after its
        imports."""
        env = {name: value for name, value in os.environ.items() if name != "PYTHONPATH"}
        proc = subprocess.run([sys.executable, str(REPO_ROOT / "scripts" / "check_engine.py")],
                              cwd=tmp_path, env=env, capture_output=True, encoding="utf-8", timeout=120)
        assert "main() missing 1 required positional argument: 'expected'" in proc.stderr

    def test_an_engine_without_compiled_modules_is_refused(self, check_engine, monkeypatch):
        monkeypatch.setattr(check_engine, "EXTENSION_SUFFIXES", [".not-compiled"])
        with pytest.raises(SystemExit, match="without a compiled module"):
            check_engine.main(VERSION)
