"""What the image has to contain for the API and its migrate service to run.

Nothing mounts the repository into the image, so a module the Dockerfile does not copy
is missing at run time however well the tests of the checkout pass.
"""
import ast
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def runtime_stage():
    """The lines of the Dockerfile's last stage, the one that becomes the image."""
    lines = [line.strip() for line in (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8").splitlines()]
    last_from = max(index for index, line in enumerate(lines) if line.startswith("FROM "))
    return lines[last_from:]


def shipped_paths():
    """Every file or folder of this repository that the image receives."""
    paths = set()
    for line in runtime_stage():
        words = line.split()
        if words[:1] == ["COPY"] and not words[1].startswith("--from"):
            paths.update(REPO_ROOT / word for word in words[1:-1])
    return paths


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


def test_image_ships_every_module_the_application_imports():
    """Follow the imports from the API and from the migrate service's entry points."""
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

    # The walk itself works: one module of every kind the application consists of.
    assert {
        REPO_ROOT / name
        for name in ("version.py", "config.py", "deps.py", "routers/system.py", "services/orders_recorder.py",
                     "utils/core_compatibility.py", "models/trading.py", "database/repositories/order_repository.py")
    } <= needed

    shipped = shipped_paths()
    missing = sorted(
        str(path.relative_to(REPO_ROOT)) for path in needed
        if path not in shipped and not shipped & set(path.parents)
    )
    assert missing == [], f"the Dockerfile does not copy {missing}"


def test_image_ships_the_modules_loaded_by_name():
    """utils/file_system.py builds these names at run time, so no import statement shows them."""
    assert {REPO_ROOT / "bots" / "controllers", REPO_ROOT / "bots" / "scripts"} <= shipped_paths()


def test_migrate_script_finds_the_venv_of_the_image():
    """`bash scripts/run-migrations.sh` takes python and alembic from PATH, and asyncpg
    from that python. All three are in the venv, which has to come first on PATH."""
    stage = runtime_stage()
    assert "COPY --from=builder /hummingbot-api/.venv /hummingbot-api/.venv" in stage
    assert "WORKDIR /hummingbot-api" in stage
    assert 'ENV PATH="/hummingbot-api/.venv/bin:$PATH"' in stage

    script = (REPO_ROOT / "scripts" / "run-migrations.sh").read_text(encoding="utf-8")
    assert "conda" not in script


def test_lock_file_does_not_name_the_pypi_engine():
    """The engine is the owner's fork. The upstream package on PyPI has the same name and
    no NonKYC connector, so an image built from a lock file that names it cannot start.

    Expected to fail until the operator regenerates uv.lock against the engine's own
    package; until then the test is listed in test/upgrade_quarantine.txt.
    """
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text(encoding="utf-8"))
    from_pypi = [
        f"{package['name']} {package['version']}" for package in lock["package"]
        if package["name"] == "hummingbot" and "pypi.org" in package["source"].get("registry", "")
    ]
    assert from_pypi == [], f"uv.lock installs the upstream engine from PyPI: {from_pypi}"
