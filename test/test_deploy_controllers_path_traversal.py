"""SEC-058: the controllers list re-read from the deployed script config is attacker-controlled.

`DockerService.create_hummingbot_instance` reads `controllers_config` back off the script config
YAML (which any authenticated caller can write through `POST /scripts/configs/{name}`) and used to
join every entry into a source and a destination path without validating it. These tests pin that
one unsafe entry refuses the whole deployment before any other file is opened, and that only safe
single-component names are ever copied. Upstream skipped such an entry; in this fork a bot must not
start without a controller that its script names.
"""
import builtins
import os
import shutil

import pytest
import yaml

from config import settings
from models import V2ControllerDeployment
from services.docker_service import DockerService
from services.resume_service import ResumeAbortReason, ResumeError


def _build_bots_tree(root, controllers_config):
    """Lay out the minimal bots/ tree create_hummingbot_instance expects under `root`."""
    credentials_dir = root / "bots" / "credentials" / "master_account"
    credentials_dir.mkdir(parents=True)
    (credentials_dir / "conf_client.yml").write_text("instance_id: placeholder\n")

    scripts_dir = root / "bots" / "conf" / "scripts"
    scripts_dir.mkdir(parents=True)
    (scripts_dir / "evil.yml").write_text(yaml.dump({"controllers_config": controllers_config}))

    controllers_dir = root / "bots" / "conf" / "controllers"
    controllers_dir.mkdir(parents=True)
    (controllers_dir / "good.yml").write_text("controller_name: good\n")
    (controllers_dir / "better.yml").write_text("controller_name: better\n")

    # A file outside bots/ that a traversal entry would exfiltrate into the instance dir.
    (root / "secret.txt").write_text("DB_PASSWORD=hunter2\n")


async def _deploy(root, monkeypatch, controllers_config):
    _build_bots_tree(root, controllers_config)
    monkeypatch.chdir(root)
    # No config password => the deployment bails out right after the config copy, so the test
    # never needs a live Docker daemon.
    monkeypatch.setattr(settings.security, "config_password", "")

    service = DockerService.__new__(DockerService)
    service.SOURCE_PATH = str(root)
    service.client = None
    deployment = V2ControllerDeployment(
        instance_name="testbot",
        credentials_profile="master_account",
        controllers_config=["good.yml"],
        script_config="evil.yml",
    )
    await service.create_hummingbot_instance(deployment)
    return root / "bots" / "instances" / "testbot" / "conf" / "controllers"


async def _assert_refused_unopened(root, monkeypatch, controllers_config) -> str:
    """The deployment is refused, the script config is the only file it opened, and nothing of the
    instance is left. Returns the message."""
    opened = []

    def recorded(real):
        def call(path, *args, **kwargs):
            opened.append(os.path.basename(str(path)))
            return real(path, *args, **kwargs)
        return call

    with monkeypatch.context() as patched:
        patched.setattr(builtins, "open", recorded(builtins.open))
        for copy in ("copy2", "copytree"):
            patched.setattr(shutil, copy, recorded(getattr(shutil, copy)))
        with pytest.raises(ResumeError) as refused:
            await _deploy(root, monkeypatch, controllers_config)

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_UNSAFE
    assert opened == ["evil.yml"]
    assert list((root / "bots" / "instances").iterdir()) == []
    return refused.value.message


@pytest.mark.parametrize(
    "entry",
    [
        "../../../secret.txt",          # lands on bots/instances/secret.txt with the old code
        "../../../../etc/hosts",        # escapes the repo entirely
        "/etc/hosts",                   # absolute path
        "subdir/good.yml",              # separator inside the name
        "..",
    ],
)
async def test_a_traversal_controller_entry_is_never_copied(tmp_path, monkeypatch, entry):
    # The safe entry before it is not opened either.
    message = await _assert_refused_unopened(tmp_path, monkeypatch, ["good.yml", entry])

    assert f"'{entry}'" in message
    # Nothing was written anywhere outside the instance's own conf/controllers directory.
    assert not (tmp_path / "bots" / "instances" / "secret.txt").exists()
    assert (tmp_path / "secret.txt").read_text() == "DB_PASSWORD=hunter2\n"


async def test_a_non_string_controller_entry_is_refused(tmp_path, monkeypatch):
    message = await _assert_refused_unopened(tmp_path, monkeypatch, [{"controller": "good.yml"}])

    assert "is not a string" in message


async def test_well_formed_controller_entries_are_still_copied(tmp_path, monkeypatch):
    destination = await _deploy(tmp_path, monkeypatch, ["good.yml", "better.yml"])

    assert sorted(p.name for p in destination.iterdir()) == ["better.yml", "good.yml"]
    assert (destination / "good.yml").read_text() == "controller_name: good\n"
    assert (destination / "better.yml").read_text() == "controller_name: better\n"
