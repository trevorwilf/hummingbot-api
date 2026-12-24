"""API-2.2: what a deployment refuses, and what it writes into the instance.

The real ``create_hummingbot_instance`` runs on a real folder tree. Only the Docker client is a
stand-in. An unsafe controller name is tested in ``test/test_deploy_controllers_path_traversal.py``.
"""
import os
import shutil
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from docker.errors import NotFound
from fastapi import HTTPException

from config import BrokerSettings, settings
from models import V2ControllerDeployment
from routers.bot_orchestration import deploy_v2_controllers
from services import docker_service
from services.docker_service import DockerService
from services.resume_service import ResumeAbortReason, ResumeError, preview_resume

NAME = "LADDER_BOT-20261201-101010"
SCRIPT = f"{NAME}.yml"
XMR = b"# the comment stays\r\nid: xmr\r\ncontroller_name: range_inventory_ladder\r\n"
LTC = b"id: ltc\nresume_mode: off\ncontroller_name: range_inventory_ladder\n"
LTC_STAGED = b"id: ltc\ncontroller_name: range_inventory_ladder\n"
BRIDGE = {"mqtt_host": "broker.template", "mqtt_username": "template-user", "mqtt_password": "template-word"}


@pytest.fixture
def bots(tmp_path, monkeypatch):
    """A bots/ tree with a credentials profile, two controllers and a script that names both."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(settings.security, "config_password", "throwaway")
    monkeypatch.setattr(docker_service, "ensure_gateway_certs", MagicMock())
    monkeypatch.setattr(docker_service, "gateway_certs_dir", MagicMock(return_value=str(tmp_path / "certs")))
    bots = tmp_path / "bots"
    for folder in ("credentials/master_account", "conf/scripts", "conf/controllers", "instances"):
        (bots / folder).mkdir(parents=True)
    (bots / "credentials/master_account/conf_client.yml").write_text(
        yaml.safe_dump({"instance_id": "template", "mqtt_bridge": BRIDGE}), encoding="utf-8")
    (bots / "conf/controllers/xmr.yml").write_bytes(XMR)
    (bots / "conf/controllers/ltc.yml").write_bytes(LTC)
    write_script(bots, ["ltc.yml", "xmr.yml"])
    return bots


@pytest.fixture
def client():
    client = MagicMock()
    client.containers.get.side_effect = NotFound("no such container")
    return client


def write_script(bots, controllers):
    (bots / "conf/scripts" / SCRIPT).write_text(
        yaml.safe_dump({"script_file_name": "v2_with_controllers.py", "controllers_config": controllers}),
        encoding="utf-8")


def make_service(client):
    service = DockerService.__new__(DockerService)
    service.SOURCE_PATH = os.getcwd()
    service.db_manager = None
    service.client = client
    return service


def deployment(**overrides):
    return V2ControllerDeployment(**{
        "instance_name": NAME, "credentials_profile": "master_account",
        "controllers_config": ["ltc.yml", "xmr.yml"], "script_config": SCRIPT, **overrides})


def client_config(bots):
    return yaml.safe_load((bots / "instances" / NAME / "conf/conf_client.yml").read_text(encoding="utf-8"))


def assert_nothing_deployed(bots, client):
    assert os.listdir(bots / "instances") == []  # also no staging folder
    client.containers.run.assert_not_called()


# ---------------------------------------------------------------------------
# A normal deployment
# ---------------------------------------------------------------------------

async def test_a_deployment_with_two_controllers(bots, client, monkeypatch):
    renames = []

    def rename(src, dst):
        renames.append((sorted(os.listdir(os.path.join(src, "conf", "controllers"))), os.path.basename(dst)))
        os.rename(src, dst)

    monkeypatch.setattr(docker_service, "_rename", rename)

    response = await make_service(client).create_hummingbot_instance(deployment())

    assert response["success"] is True
    # Complete before it gets its name, and renamed once.
    assert renames == [(["ltc.yml", "xmr.yml"], NAME)]
    assert os.listdir(bots / "instances") == [NAME]
    conf = bots / "instances" / NAME / "conf"
    assert (conf / "controllers/xmr.yml").read_bytes() == XMR
    assert (conf / "controllers/ltc.yml").read_bytes() == LTC_STAGED  # the engine refuses resume_mode
    assert (conf / "scripts" / SCRIPT).read_bytes() == (bots / "conf/scripts" / SCRIPT).read_bytes()
    assert client_config(bots)["instance_id"] == NAME
    client.containers.run.assert_called_once()
    assert client.containers.run.call_args.kwargs["environment"]["SCRIPT_CONFIG"] == SCRIPT


# ---------------------------------------------------------------------------
# Refused, and nothing is left
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("is_a_folder", [False, True], ids=["no_file", "a_folder"])
async def test_a_missing_controller_refuses_the_deployment(bots, client, is_a_folder):
    if is_a_folder:
        (bots / "conf/controllers/gone.yml").mkdir()
    write_script(bots, ["ltc.yml", "gone.yml", "xmr.yml"])

    with pytest.raises(ResumeError) as refused:
        await make_service(client).create_hummingbot_instance(deployment())

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_MISSING
    assert "'gone.yml'" in refused.value.message
    assert_nothing_deployed(bots, client)


@pytest.mark.parametrize("content, why", [
    (None, "not found"),
    (b"controllers_config: [xmr.yml\n", "Invalid YAML"),
    (b"controllers_config:\n  - xmr.yml  # \xe9\n", "codec can't decode"),
    (b"", "empty or not a mapping"),
    (b"- xmr.yml\n", "empty or not a mapping"),
    (b"controllers_config: xmr.yml\n", "not a list"),
], ids=["no_file", "broken_yaml", "not_utf8", "empty", "a_list", "names_as_text"])
async def test_an_unreadable_script_config_refuses_the_deployment(bots, client, content, why):
    """The bot started all the same, without its ladder."""
    script = bots / "conf/scripts" / SCRIPT
    script.unlink()
    if content is not None:
        script.write_bytes(content)

    with pytest.raises(ResumeError) as refused:
        await make_service(client).create_hummingbot_instance(deployment())

    assert refused.value.reason is ResumeAbortReason.SCRIPT_CONFIG_UNREADABLE
    assert f"'{SCRIPT}'" in refused.value.message and why in refused.value.message
    assert_nothing_deployed(bots, client)


async def test_a_copy_that_fails_half_way_leaves_nothing(bots, client, monkeypatch):
    """The disk is full at the second controller. That was logged, and the bot started with the first."""
    real_copy, staged = shutil.copy2, []

    def copy(src, dst, *args, **kwargs):
        if os.path.basename(dst) == "xmr.yml":
            staged.extend(os.listdir(os.path.dirname(dst)))
            with open(dst, "wb") as half:
                half.write(XMR[:10])
            raise OSError("disk full")
        return real_copy(src, dst, *args, **kwargs)

    monkeypatch.setattr(shutil, "copy2", copy)

    with pytest.raises(OSError, match="disk full"):
        await make_service(client).create_hummingbot_instance(deployment())

    assert staged == ["ltc.yml"]
    assert_nothing_deployed(bots, client)


async def test_the_preview_refuses_a_missing_controller_as_well(bots, client):
    with pytest.raises(ResumeError) as refused:
        await preview_resume(
            deployment=deployment(controllers_config=["xmr", "gone"]), bots_path=bots, docker_client=client)

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_MISSING
    assert "'gone.yml'" in refused.value.message


@pytest.mark.parametrize("controllers, deployed", [(["ltc", "xmr"], True), (["ltc", "gone"], False)],
                         ids=["deployed", "refused"])
async def test_the_route_keeps_its_script_config_only_for_a_bot(bots, client, controllers, deployed):
    """The route writes a script config of its own for every deployment."""
    bots_manager = MagicMock(create_bot_run=AsyncMock())
    request = deployment(instance_name="LADDER_BOT", controllers_config=controllers, script_config=None)

    async def call():
        return await deploy_v2_controllers(
            request, docker_manager=make_service(client), bots_manager=bots_manager)

    if deployed:
        name = (await call())["unique_instance_name"]
        assert sorted(os.listdir(bots / "conf/scripts")) == sorted([SCRIPT, f"{name}.yml"])
        assert os.listdir(bots / "instances") == [name]
        bots_manager.create_bot_run.assert_awaited_once()
        return

    with pytest.raises(HTTPException) as refused:
        await call()
    assert refused.value.status_code == 409
    assert refused.value.detail["reason"] == "CONTROLLER_CONFIG_MISSING"
    assert "'gone.yml'" in refused.value.detail["detail"]
    assert os.listdir(bots / "conf/scripts") == [SCRIPT]  # the one that was there before
    assert_nothing_deployed(bots, client)
    bots_manager.create_bot_run.assert_not_awaited()


# ---------------------------------------------------------------------------
# The login for the broker
# ---------------------------------------------------------------------------

def set_broker_login(monkeypatch, **env):
    """The settings as the API reads them from its environment at the start."""
    for name in ("BROKER_USERNAME", "BROKER_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(settings, "broker", BrokerSettings())


@pytest.mark.parametrize("env, login", [
    ({}, ("template-user", "template-word")),
    ({"BROKER_USERNAME": "", "BROKER_PASSWORD": ""}, ("template-user", "template-word")),
    ({"BROKER_USERNAME": "own-user", "BROKER_PASSWORD": "own-word"}, ("own-user", "own-word")),
    # The API itself connects with this pair, so the broker accepts it from the bot as well.
    ({"BROKER_PASSWORD": "own-word"}, ("admin", "own-word")),
], ids=["none", "empty", "both", "only_the_password"])
async def test_the_broker_login_of_an_instance(bots, client, monkeypatch, env, login):
    set_broker_login(monkeypatch, **env)

    await make_service(client).create_hummingbot_instance(deployment())

    assert client_config(bots)["mqtt_bridge"] == {
        "mqtt_host": "broker.template", "mqtt_username": login[0], "mqtt_password": login[1]}


async def test_without_a_login_a_template_without_the_section_gets_none(bots, client, monkeypatch):
    set_broker_login(monkeypatch)
    (bots / "credentials/master_account/conf_client.yml").write_text("instance_id: template\n", encoding="utf-8")

    await make_service(client).create_hummingbot_instance(deployment())

    assert "mqtt_bridge" not in client_config(bots)
