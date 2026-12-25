"""A test file leaves the process as it found it (API-3.3).

In the whole suite the application is loaded before these files run, so what one of them leaves behind harms nobody there.
It harmed whoever ran only some of them. So a pytest of its own runs them here, in the order that failed.
"""
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_the_connector_service_tests_pass_after_their_neighbours():
    command = [
        sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
        "tests/test_copyforward_router.py", "tests/test_packaging.py", "tests/test_unified_connector_service.py",
        # In test/upgrade_quarantine.txt: it fails until the operator has locked the engine.
        "--deselect", "tests/test_packaging.py::test_lock_file_does_not_name_the_pypi_engine",
    ]

    result = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, encoding="utf-8", errors="replace", timeout=600)

    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
