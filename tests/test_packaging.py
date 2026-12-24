"""What the image has to contain for the API and its migrate service to run.

Nothing mounts the repository into the image, so a module the Dockerfile does not copy
to its place is missing at run time however well the tests of the checkout pass.
"""
import ast
import functools
import posixpath
import re
import tomllib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
IMAGE_ROOT = "/hummingbot-api"


def read(name):
    return (REPO_ROOT / name).read_text(encoding="utf-8")


def runtime_stage(dockerfile):
    """The lines of the Dockerfile's last stage, the one that becomes the image."""
    lines = [line.strip() for line in dockerfile.splitlines()]
    last_from = max(index for index, line in enumerate(lines) if line.startswith("FROM "))
    return lines[last_from:]


def image_paths(relative, dockerfile):
    """Every path at which the image has this file of the repository."""
    workdir = "/"
    paths = set()
    for line in runtime_stage(dockerfile):
        words = line.split()
        if words[:1] == ["WORKDIR"]:
            workdir = posixpath.join(workdir, words[1])
        elif words[:1] == ["COPY"] and not words[1].startswith("--from"):
            *sources, destination = [word for word in words[1:] if not word.startswith("--")]
            into_folder = len(sources) > 1 or posixpath.basename(destination) in ("", ".")
            for source in sources:
                if (REPO_ROOT / source).is_dir() and relative.is_relative_to(source):
                    tail = relative.relative_to(source).as_posix()  # the contents, not the folder itself
                elif relative == Path(source):
                    tail = relative.name if into_folder else ""
                else:
                    continue
                paths.add(posixpath.normpath(posixpath.join(workdir, destination, tail)))
    return paths


WILDCARDS = {"**/": "(?:.*/)?", "**": ".*", "*": "[^/]*", "?": "[^/]"}


def excluded_from_build(relative, dockerignore):
    """.dockerignore as Docker reads it: a pattern starts at the root, a match covers what
    lies below it, and the last line that matches decides."""
    candidates = [path.as_posix() for path in (relative, *relative.parents)]
    excluded = False
    for line in dockerignore.splitlines():
        pattern = line.strip()
        if not pattern or pattern.startswith("#"):
            continue
        parts = re.split(r"(\*\*/|\*\*|\*|\?|\[[^]]+\])", pattern.removeprefix("!").strip("/"))
        regex = "".join(WILDCARDS.get(part) or (part if part.startswith("[") else re.escape(part)) for part in parts)
        if any(re.fullmatch(regex, candidate) for candidate in candidates):
            excluded = not pattern.startswith("!")
    return excluded


def missing_from_image(files, dockerfile, dockerignore):
    """The files that the image does not have at the path at which the checkout has them."""
    missing = []
    for relative in sorted(files):
        if excluded_from_build(relative, dockerignore):
            missing.append(f"{relative.as_posix()}: excluded by .dockerignore")
        elif f"{IMAGE_ROOT}/{relative.as_posix()}" not in image_paths(relative, dockerfile):
            missing.append(f"{relative.as_posix()}: not copied to its place")
    return missing


def imported_names(path):
    """Dotted names that `path` imports anywhere, including inside functions."""
    package = path.relative_to(REPO_ROOT).parent.parts
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            prefix = package[:len(package) - node.level + 1] if node.level else ()
            module = ".".join([*prefix, *([node.module] if node.module else [])])
            yield module
            yield from (f"{module}.{alias.name}" for alias in node.names)


def local_files(dotted_name):
    """The files of this repository that importing the name executes; none if it is installed."""
    files = []
    location = REPO_ROOT
    for part in dotted_name.split("."):
        location = location / part
        if location.is_dir():
            if (location / "__init__.py").is_file():
                files.append(location / "__init__.py")
        else:
            if location.with_suffix(".py").is_file():
                files.append(location.with_suffix(".py"))
            break
    return files


@functools.cache
def required_files():
    """What the API and the migrate service open or import, relative to the repository.

    The imports are followed from the entry points of both."""
    pending = [
        REPO_ROOT / "main.py",
        REPO_ROOT / "alembic" / "env.py",
        REPO_ROOT / "database" / "baseline_adoption.py",
        *(REPO_ROOT / "alembic" / "versions").glob("*.py"),
        *(REPO_ROOT / "scripts").glob("*.py"),
    ]
    needed = set()
    while pending:
        path = pending.pop()
        if path not in needed:
            needed.add(path)
            for name in imported_names(path):
                pending.extend(local_files(name))
    return frozenset(path.relative_to(REPO_ROOT) for path in needed) | {
        Path("alembic.ini"), Path("scripts/run-migrations.sh"),
    }


def test_image_ships_every_module_the_application_imports():
    needed = required_files()
    # The walk itself works: one module of every kind the application consists of.
    assert {
        Path(name)
        for name in ("version.py", "config.py", "deps.py", "routers/system.py", "services/orders_recorder.py",
                     "utils/core_compatibility.py", "models/trading.py", "database/repositories/order_repository.py")
    } <= needed

    assert missing_from_image(needed, read("Dockerfile"), read(".dockerignore")) == []


def test_image_ships_the_modules_loaded_by_name():
    """utils/file_system.py builds these names at run time, so no import statement shows them."""
    files = {path.relative_to(REPO_ROOT)
             for folder in ("bots/controllers", "bots/scripts") for path in (REPO_ROOT / folder).rglob("*.py")}
    assert {Path("bots/controllers/generic/pmm_mister.py"), Path("bots/scripts/v2_with_controllers.py")} <= files
    assert missing_from_image(files, read("Dockerfile"), read(".dockerignore")) == []


@pytest.mark.parametrize("name, old, new, reason", [
    ("Dockerfile", "COPY database ./database", "COPY database ./other", "not copied to its place"),
    ("Dockerfile", "COPY database ./database", "COPY database ./", "not copied to its place"),
    ("Dockerfile", "COPY database ./database", "", "not copied to its place"),
    ("Dockerfile", "WORKDIR /hummingbot-api", "WORKDIR /app", "not copied to its place"),
    (".dockerignore", "*.md", "database/baseline_adoption.py", "excluded by .dockerignore"),
    (".dockerignore", "*.md", "**/baseline_*.py", "excluded by .dockerignore"),
    (".dockerignore", "*.md", "database/", "excluded by .dockerignore"),
])
def test_a_module_that_does_not_reach_its_place_is_reported(name, old, new, reason):
    """The two tests above can fail: the same check on a build that loses one module."""
    texts = {"Dockerfile": read("Dockerfile"), ".dockerignore": read(".dockerignore")}
    assert old in texts[name]
    texts[name] = texts[name].replace(old, new)
    assert f"database/baseline_adoption.py: {reason}" in missing_from_image(
        required_files(), texts["Dockerfile"], texts[".dockerignore"])


def test_migrate_script_finds_the_venv_of_the_image():
    """`bash scripts/run-migrations.sh` takes python and alembic from PATH, and asyncpg
    from that python. All three are in the venv, which has to come first on PATH."""
    stage = runtime_stage(read("Dockerfile"))
    assert "COPY --from=builder /hummingbot-api/.venv /hummingbot-api/.venv" in stage
    assert "WORKDIR /hummingbot-api" in stage
    assert 'ENV PATH="/hummingbot-api/.venv/bin:$PATH"' in stage

    assert "conda" not in read("scripts/run-migrations.sh")


def lock_problems(lock, pyproject):
    """Why `uv sync --locked` could not build this image from the lock file."""
    problems = [
        f"{package['name']} {package['version']} comes from PyPI" for package in lock["package"]
        if package["name"] == "hummingbot" and "pypi.org" in package["source"].get("registry", "")
    ]
    application = next(package for package in lock["package"] if package["name"] == pyproject["project"]["name"])
    locked = {dependency["name"] for dependency in application["dependencies"]}
    locked &= {package["name"] for package in lock["package"]}
    declared = {re.sub(r"[-_.]+", "-", re.match(r"[A-Za-z0-9._-]+", dependency).group()).lower()
                for dependency in pyproject["project"]["dependencies"]}
    return problems + [f"{name} is declared but not locked" for name in sorted(declared - locked)]


def test_lock_file_does_not_name_the_pypi_engine():
    """The engine is the owner's fork. The upstream package on PyPI has the same name and
    no NonKYC connector, so an image built from a lock file that names it cannot start.
    The Dockerfile installs with `uv sync --locked`, which also refuses a lock file that
    lacks a declared dependency; today that is alembic, which the migrate service runs.

    Expected to fail until the operator regenerates uv.lock against the engine's own
    package; until then the test is listed in test/upgrade_quarantine.txt.
    """
    assert "RUN uv sync --locked --no-dev" in read("Dockerfile")
    assert lock_problems(tomllib.loads(read("uv.lock")), tomllib.loads(read("pyproject.toml"))) == []


def test_the_lock_check_names_each_problem():
    """The test above is in the quarantine and does not run; its check is proven here."""
    pyproject = {"project": {"name": "hummingbot-api",
                             "dependencies": ["hummingbot==1", "alembic>=1.18.0", "TA-Lib>=0.6.4"]}}

    def lock(registry, *locked):
        application = {"name": "hummingbot-api", "source": {"virtual": "."},
                       "dependencies": [{"name": name} for name in ("hummingbot", *locked)]}
        packages = [{"name": name, "version": "1", "source": {"registry": registry}} for name in ("hummingbot", *locked)]
        return {"package": [application, *packages]}

    assert lock_problems(lock("https://packages.invalid/simple", "alembic", "ta-lib"), pyproject) == []
    assert lock_problems(lock("https://pypi.org/simple", "ta-lib"), pyproject) == [
        "hummingbot 1 comes from PyPI", "alembic is declared but not locked"]
