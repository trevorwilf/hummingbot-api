"""SEC-058: the controllers list re-read from the deployed script config is attacker-controlled.

`DockerService.create_hummingbot_instance` reads `controllers_config` back off the script config
YAML (which any authenticated caller can write through `POST /scripts/configs/{name}`) and used to
join every entry into a source and a destination path without validating it. These tests pin that
one unsafe entry refuses the whole deployment before any other file is opened, and that only safe
single-component names are ever copied. Upstream skipped such an entry; in this fork a bot must not
start without a controller that its script names.
"""
import builtins
import io
import os
import shutil
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

from config import settings
from models import V2ControllerDeployment
from services import docker_service
from services.docker_service import DockerService
from services.resume_service import ResumeAbortReason, ResumeError

# The engine skips a controller without a type or a name, so this fork refuses to deploy one.
GOOD = "controller_type: market_making\ncontroller_name: good\n"
BETTER = "controller_type: market_making\ncontroller_name: better\n"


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
    (controllers_dir / "good.yml").write_text(GOOD)
    (controllers_dir / "better.yml").write_text(BETTER)

    # A file outside bots/ that a traversal entry would exfiltrate into the instance dir.
    (root / "secret.txt").write_text("DB_PASSWORD=hunter2\n")


def _link_out(link, target):
    """A real link at `link` to the file `target`. Windows allows that only with a privilege; a
    junction to the folder of `target` needs none and resolves outside just the same."""
    try:
        os.symlink(target, link)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        _winapi.CreateJunction(str(target.parent), str(link))


@contextmanager
def _recorded_files(monkeypatch):
    """The names of all files that are opened or copied. `pathlib` opens through `io.open`."""
    opened = []

    def recorded(real):
        def call(path, *args, **kwargs):
            if not isinstance(path, int):  # not a descriptor
                opened.append(os.path.basename(str(path)))
            return real(path, *args, **kwargs)
        return call

    with monkeypatch.context() as patched:
        patched.setattr(builtins, "open", recorded(builtins.open))
        patched.setattr(io, "open", recorded(io.open))
        for copy in ("copy2", "copytree"):
            patched.setattr(shutil, copy, recorded(getattr(shutil, copy)))
        yield opened


async def _create_instance(root, monkeypatch):
    monkeypatch.chdir(root)
    # No config password => the deployment bails out right after the config copy, so the test
    # never needs a live Docker daemon. Before the copy it only asks for the VPN container and for the
    # one of the API, which is in the network of the first.
    monkeypatch.setattr(settings.security, "config_password", "")
    vpn = SimpleNamespace(id="5e" * 32, attrs={"State": {"Status": "running"}})
    api = SimpleNamespace(id="a1" * 32, attrs={"HostConfig": {"NetworkMode": f"container:{vpn.id}"}})

    service = DockerService.__new__(DockerService)
    service.SOURCE_PATH = str(root)
    service.client = MagicMock()
    service.client.containers.get.side_effect = lambda name: api if name == docker_service._self_container_id() else vpn
    deployment = V2ControllerDeployment(
        instance_name="testbot",
        credentials_profile="master_account",
        controllers_config=["good.yml"],
        script_config="evil.yml",
    )
    await service.create_hummingbot_instance(deployment)
    return root / "bots" / "instances" / "testbot" / "conf" / "controllers"


async def _assert_refused_unopened(root, monkeypatch) -> str:
    """The deployment is refused, the script config is the only file it opened, and nothing of the
    instance is left. Returns the message."""
    with _recorded_files(monkeypatch) as opened:
        with pytest.raises(ResumeError) as refused:
            await _create_instance(root, monkeypatch)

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
    _build_bots_tree(tmp_path, ["good.yml", entry])
    message = await _assert_refused_unopened(tmp_path, monkeypatch)

    assert f"'{entry}'" in message
    # Nothing was written anywhere outside the instance's own conf/controllers directory.
    assert not (tmp_path / "bots" / "instances" / "secret.txt").exists()
    assert (tmp_path / "secret.txt").read_text() == "DB_PASSWORD=hunter2\n"


async def test_a_non_string_controller_entry_is_refused(tmp_path, monkeypatch):
    _build_bots_tree(tmp_path, [{"controller": "good.yml"}])
    message = await _assert_refused_unopened(tmp_path, monkeypatch)

    assert "is not a string" in message


async def test_a_safe_name_that_links_out_of_the_controllers_folder_is_refused(tmp_path, monkeypatch):
    """The name alone is fine, so only the check of the resolved source path can refuse it."""
    _build_bots_tree(tmp_path, ["good.yml", "linked.yml"])
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "stolen.yml").write_text("controller_name: stolen\n")
    _link_out(tmp_path / "bots" / "conf" / "controllers" / "linked.yml", outside / "stolen.yml")

    message = await _assert_refused_unopened(tmp_path, monkeypatch)

    assert "'linked.yml'" in message and "resolves outside" in message


def test_a_destination_that_links_out_of_the_instance_is_refused(tmp_path, monkeypatch):
    """A safe name and a good source: only the check of the resolved destination path can refuse it."""
    source, destination, outside = tmp_path / "source", tmp_path / "destination", tmp_path / "outside"
    for folder in (source, destination, outside):
        folder.mkdir()
    (source / "first.yml").write_text("controller_name: first\n")
    (source / "good.yml").write_text("controller_name: good\n")
    (outside / "kept.yml").write_text("controller_name: kept\n")
    _link_out(destination / "good.yml", outside / "kept.yml")

    with _recorded_files(monkeypatch) as opened:
        with pytest.raises(ResumeError) as refused:
            DockerService._stage_controller_configs(["first.yml", "good.yml"], str(source), str(destination))

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_UNSAFE
    assert "'good.yml'" in refused.value.message and "resolves outside" in refused.value.message
    assert opened == []
    assert os.listdir(destination) == ["good.yml"]  # the link itself
    assert os.listdir(outside) == ["kept.yml"]
    assert (outside / "kept.yml").read_text() == "controller_name: kept\n"


def test_the_record_contains_what_pathlib_reads(tmp_path, monkeypatch):
    """The tests above prove nothing if a read can pass unseen."""
    (tmp_path / "read.yml").write_text("a: 1\n")

    with _recorded_files(monkeypatch) as opened:
        (tmp_path / "read.yml").read_bytes()

    assert opened == ["read.yml"]


async def test_well_formed_controller_entries_are_still_copied(tmp_path, monkeypatch):
    _build_bots_tree(tmp_path, ["good.yml", "better.yml"])
    destination = await _create_instance(tmp_path, monkeypatch)

    assert sorted(p.name for p in destination.iterdir()) == ["better.yml", "good.yml"]
    assert (destination / "good.yml").read_text() == GOOD
    assert (destination / "better.yml").read_text() == BETTER
