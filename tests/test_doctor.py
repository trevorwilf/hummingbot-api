"""doctor.sh judges the login as the API does (API-2.3). The script itself runs, on a throwaway .env, and sees nothing of this
machine: every command it would ask for Docker, the network or the open ports is a stand-in."""
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from config import SecuritySettings
from test_migrations import _BASH

DOCTOR = Path(__file__).resolve().parent.parent / "doctor.sh"
OWN = {
    "HBOT_API_USERNAME": "own-user",
    "HBOT_API_PASSWORD": "own-login-word",
    "HBOT_API_CONFIG_PASSWORD": "own-config-word",
}
DEFAULT_USER, DEFAULT_PASSWORD, DEFAULT_CONFIG_PASSWORD = (
    SecuritySettings.model_fields[name].default for name in ("username", "password", "config_password")
)
GOOD, WARNING, FAILED = "✓", "!", "✗"
STAND_INS = {
    "docker": "exit 1",
    "curl": "printf '%s\\n' \"$*\" >> curl.log\nprintf 200",  # writes down what it was asked
    "ss": "echo 'LISTEN 0 1 stand-in:8000 *:*'",
    "lsof": "exit 1",  # asked where there is no ss
}


@pytest.mark.skipif(_BASH is None, reason="a working bash is required to exercise doctor.sh")
class TestTheLogin:

    @pytest.fixture
    def doctor(self, tmp_path):
        """Run it with this login in .env: ({setting: badge}, the login of the first request)."""
        def _doctor(login):
            shutil.copy(DOCTOR, tmp_path / "doctor.sh")
            (tmp_path / ".env").write_text("".join(f"{k}={v}\n" for k, v in login.items()), encoding="utf-8", newline="\n")
            (tmp_path / "bin").mkdir()
            for name, body in STAND_INS.items():
                stand_in = tmp_path / "bin" / name
                stand_in.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8", newline="\n")
                stand_in.chmod(0o755)

            proc = subprocess.run([_BASH, "-c", 'PATH="$PWD/bin:$PATH" exec "$BASH" ./doctor.sh'],
                                  cwd=tmp_path, capture_output=True, encoding="utf-8", timeout=120)

            assert "bound to stand-in only" in proc.stdout  # the open ports came from the stand-in, not from this machine
            badges = {name: badge for badge, name in re.findall(r"^    (\S) (HBOT_API_\w+) ", proc.stdout, re.MULTILINE)}
            first_request = (tmp_path / "curl.log").read_text(encoding="utf-8").splitlines()[0]
            return badges, re.search(r" -u (\S+) ", first_request).group(1)

        return _doctor

    def test_a_login_of_ones_own_is_good(self, doctor):
        assert doctor(OWN) == (dict.fromkeys(OWN, GOOD), "own-user:own-login-word")

    @pytest.mark.parametrize("how", ["not set", "set to the default"])
    def test_the_default_user_name_is_only_a_warning(self, doctor, how):
        """The API starts with it, on the NAS too, and the request has to use it."""
        login = {**OWN, "HBOT_API_USERNAME": DEFAULT_USER}
        if how == "not set":
            del login["HBOT_API_USERNAME"]
        assert doctor(login) == ({**dict.fromkeys(OWN, GOOD), "HBOT_API_USERNAME": WARNING}, f"{DEFAULT_USER}:own-login-word")

    @pytest.mark.parametrize("how", ["not set", "set to the default"])
    def test_the_default_passwords_fail(self, doctor, how):
        """The API refuses to start with either of them on the NAS."""
        login = {**OWN, "HBOT_API_PASSWORD": DEFAULT_PASSWORD, "HBOT_API_CONFIG_PASSWORD": DEFAULT_CONFIG_PASSWORD}
        if how == "not set":
            login = {"HBOT_API_USERNAME": "own-user"}
        assert doctor(login) == (
            {"HBOT_API_USERNAME": GOOD, "HBOT_API_PASSWORD": FAILED, "HBOT_API_CONFIG_PASSWORD": FAILED},
            f"own-user:{DEFAULT_PASSWORD}",
        )
