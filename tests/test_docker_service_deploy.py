"""API-2.2: what a deployment refuses, and what it writes into the instance.

The real ``create_hummingbot_instance`` runs on a real folder tree. Only the Docker client is a
stand-in. An unsafe controller name is tested in ``test/test_deploy_controllers_path_traversal.py``.
"""
import builtins
import io
import os
import shutil
from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from docker.errors import NotFound
from fastapi import HTTPException

from config import BrokerSettings, settings
from docker_stand_in import with_vpn
from models import V2ControllerDeployment, V2ScriptDeployment
from routers.bot_orchestration import deploy_v2_controllers, deploy_v2_script
from services import docker_service
from services.docker_service import DockerService
from services.resume_service import ResumeAbortReason, ResumeError, preview_resume

NAME = "LADDER_BOT-20261201-101010"
SCRIPT = f"{NAME}.yml"
XMR = b"# the comment stays\r\nid: xmr\r\ncontroller_type: generic\r\ncontroller_name: range_inventory_ladder\r\n"
LTC = b"id: ltc\nresume_mode: off\ncontroller_type: generic\ncontroller_name: range_inventory_ladder\n"
LTC_STAGED = b"id: ltc\ncontroller_type: generic\ncontroller_name: range_inventory_ladder\n"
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
    return with_vpn(client)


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
    client.containers.create.assert_not_called()


@contextmanager
def recorded_files(monkeypatch):
    """The names of all files that are opened or copied. ``pathlib`` opens through ``io.open``."""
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


def link_out(link, target):
    """A real link to the file ``target``. Windows allows that only with a privilege; a junction to
    the folder of ``target`` needs none and resolves outside just the same."""
    try:
        os.symlink(target, link)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        _winapi.CreateJunction(str(target.parent), str(link))


def break_the_second_copy(monkeypatch):
    """The disk is full at the second controller. Returns what was staged before it."""
    real_copy, staged = shutil.copy2, []

    def copy(src, dst, *args, **kwargs):
        if os.path.basename(dst) == "xmr.yml":
            staged.extend(os.listdir(os.path.dirname(dst)))
            with open(dst, "wb") as half:
                half.write(XMR[:10])
            raise OSError("disk full")
        return real_copy(src, dst, *args, **kwargs)

    monkeypatch.setattr(shutil, "copy2", copy)
    return staged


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
    client.containers.create.assert_called_once()
    assert client.containers.create.call_args.kwargs["environment"]["SCRIPT_CONFIG"] == SCRIPT


@pytest.mark.parametrize("name", [NAME, SCRIPT], ids=["without_the_extension", "with_the_extension"])
async def test_the_script_route_takes_the_name_with_or_without_its_extension(bots, client, name):
    """``GET /scripts/configs/`` lists the names without it, and the request model documents that form."""
    bots_manager = MagicMock(create_bot_run=AsyncMock())
    request = V2ScriptDeployment(
        instance_name="SCRIPT_BOT", credentials_profile="master_account", script_config=name)

    response = await deploy_v2_script(request, docker_manager=make_service(client), bots_manager=bots_manager)

    assert response["success"] is True
    conf = bots / "instances" / response["unique_instance_name"] / "conf"
    assert os.listdir(conf / "scripts") == [SCRIPT]
    assert sorted(os.listdir(conf / "controllers")) == ["ltc.yml", "xmr.yml"]
    assert client.containers.create.call_args.kwargs["environment"]["SCRIPT_CONFIG"] == SCRIPT


@pytest.mark.parametrize("content", [b"script_file_name: own.py\n", b"controllers_config:\n", b"controllers_config: []\n"],
                         ids=["absent", "blank", "empty"])
async def test_a_script_that_names_no_controller_is_deployed(bots, client, content):
    (bots / "conf/scripts" / SCRIPT).write_bytes(content)

    response = await make_service(client).create_hummingbot_instance(deployment())

    assert response["success"] is True
    assert not (bots / "instances" / NAME / "conf/controllers").exists()


# ---------------------------------------------------------------------------
# Refused, and nothing is left
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("is_a_folder", [False, True], ids=["no_file", "a_folder"])
async def test_a_missing_controller_refuses_the_deployment(bots, client, monkeypatch, is_a_folder):
    if is_a_folder:
        (bots / "conf/controllers/gone.yml").mkdir()
    write_script(bots, ["ltc.yml", "gone.yml", "xmr.yml"])

    with recorded_files(monkeypatch) as opened, pytest.raises(ResumeError) as refused:
        await make_service(client).create_hummingbot_instance(deployment())

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_MISSING
    assert "'gone.yml'" in refused.value.message
    assert opened == [SCRIPT]  # no credentials, and not the controller before it
    assert_nothing_deployed(bots, client)


NOT_A_LIST = "controllers_config is not a list"


@pytest.mark.parametrize("content, why", [
    (None, "not found"),
    (b"controllers_config: [xmr.yml\n", "Invalid YAML"),
    (b"controllers_config:\n  - xmr.yml  # \xe9\n", "codec can't decode"),
    (b"", "empty or not a mapping"),
    (b"- xmr.yml\n", "empty or not a mapping"),
    (b"controllers_config: xmr.yml\n", NOT_A_LIST),
    (b"controllers_config: false\n", NOT_A_LIST),
    (b"controllers_config: 0\n", NOT_A_LIST),
    (b"controllers_config: {}\n", NOT_A_LIST),
    (b"controllers_config: ''\n", NOT_A_LIST),
], ids=["no_file", "broken_yaml", "not_utf8", "empty", "a_list", "names_as_text", "false", "zero", "a_mapping", "no_text"])
async def test_an_unreadable_script_config_refuses_the_deployment(bots, client, monkeypatch, content, why):
    """The bot started all the same, without its ladder."""
    script = bots / "conf/scripts" / SCRIPT
    script.unlink()
    if content is not None:
        script.write_bytes(content)

    with recorded_files(monkeypatch) as opened, pytest.raises(ResumeError) as refused:
        await make_service(client).create_hummingbot_instance(deployment())

    assert refused.value.reason is ResumeAbortReason.SCRIPT_CONFIG_UNREADABLE
    assert f"'{SCRIPT}'" in refused.value.message and why in refused.value.message
    assert opened == ([] if content is None else [SCRIPT])
    assert_nothing_deployed(bots, client)


async def test_a_copy_that_fails_half_way_leaves_nothing(bots, client, monkeypatch):
    """The disk is full at the second controller. That was logged, and the bot started with the first."""
    staged = break_the_second_copy(monkeypatch)

    with pytest.raises(OSError, match="disk full"):
        await make_service(client).create_hummingbot_instance(deployment())

    assert staged == ["ltc.yml"]
    assert_nothing_deployed(bots, client)


async def test_the_preview_refuses_a_missing_controller_as_well(bots, client, monkeypatch):
    with recorded_files(monkeypatch) as opened, pytest.raises(ResumeError) as refused:
        await preview_resume(
            deployment=deployment(controllers_config=["xmr", "gone"]), bots_path=bots, docker_client=client)

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_MISSING
    assert "'gone.yml'" in refused.value.message
    assert opened == []  # not the one before it either


async def deploy_or_preview(call, bots, client, controllers):
    """The deployment reads the names from the script, the preview takes them from the request."""
    request = deployment(controllers_config=controllers)
    if call == "preview":
        return await preview_resume(deployment=request, bots_path=bots, docker_client=client)
    return await make_service(client).create_hummingbot_instance(request)


@pytest.mark.parametrize("call, read", [("deploy", [SCRIPT]), ("preview", [])], ids=["deploy", "preview"])
async def test_a_controller_that_links_out_of_its_folder_is_refused(bots, client, tmp_path, monkeypatch, call, read):
    """The preview read it, and promised a deployment that is refused."""
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside/other.yml").write_bytes(XMR)
    link_out(bots / "conf/controllers/linked.yml", tmp_path / "outside/other.yml")
    write_script(bots, ["xmr.yml", "linked.yml"])

    with recorded_files(monkeypatch) as opened, pytest.raises(ResumeError) as refused:
        await deploy_or_preview(call, bots, client, ["xmr.yml", "linked.yml"])

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_UNSAFE
    assert "'linked.yml'" in refused.value.message
    assert opened == read
    assert_nothing_deployed(bots, client)


@pytest.mark.parametrize("call", ["deploy", "preview"])
@pytest.mark.parametrize("mode", ["latest", "off"])
async def test_a_resume_mode_that_a_yaml_merge_brings_in_is_refused(bots, client, call, mode):
    """The parser of the flag did not see it: the engine got the key, and nothing was resumed."""
    (bots / "conf/controllers/merged.yml").write_text(
        f"<<: {{resume_mode: {mode}}}\nid: xmr\ncontroller_type: generic\ncontroller_name: range_inventory_ladder\n",
        encoding="utf-8")
    write_script(bots, ["ltc.yml", "merged.yml"])

    with pytest.raises(ResumeError) as refused:
        await deploy_or_preview(call, bots, client, ["ltc.yml", "merged.yml"])

    assert refused.value.reason is ResumeAbortReason.RESUME_FLAG_INVALID
    assert "'merged.yml'" in refused.value.message
    assert_nothing_deployed(bots, client)


TYPE, CONTROLLER = "controller_type: generic\n", "controller_name: range_inventory_ladder\n"


@pytest.mark.parametrize("call", ["deploy", "preview"])
@pytest.mark.parametrize("content, why", [
    # The engine keeps its controllers by id, so only the second of two would run.
    (f"id: ltc\n{TYPE}{CONTROLLER}", "same id 'ltc'"),
    (f"id: '  ltc '\n{TYPE}{CONTROLLER}", "same id 'ltc'"),
    # It skips a file without one of these two with a line in its log, and the deployment was reported as a success.
    (f"id: own\n{CONTROLLER}", "'controller_type'"),
    (f"id: own\ncontroller_type:\n{CONTROLLER}", "'controller_type'"),
    (f"id: own\ncontroller_type: '  '\n{CONTROLLER}", "'controller_type'"),
    (f"id: own\ncontroller_type: 7\n{CONTROLLER}", "'controller_type'"),
    (f"id: own\n{TYPE}", "'controller_name'"),
    (f"id: own\n{TYPE}controller_name: ''\n", "'controller_name'"),
    (f"id: own\n{TYPE}controller_name: [range_inventory_ladder]\n", "'controller_name'"),
    ("", "empty or not a mapping"),
    ("- id: own\n", "empty or not a mapping"),
    (f"id: [own\n{TYPE}{CONTROLLER}", "cannot be read"),
], ids=["same_id", "same_id_after_stripping", "no_type", "null_type", "blank_type", "a_number_as_type", "no_name", "empty_name",
        "a_list_as_name", "empty", "a_list", "broken_yaml"])
async def test_a_controller_that_would_never_start_is_refused(bots, client, call, content, why):
    """The bot came up without this ladder, or without the other one of its id."""
    (bots / "conf/controllers/bad.yml").write_text(content, encoding="utf-8")
    write_script(bots, ["ltc.yml", "xmr.yml", "bad.yml"])

    with pytest.raises(ResumeError) as refused:
        await deploy_or_preview(call, bots, client, ["ltc.yml", "xmr.yml", "bad.yml"])

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_INVALID
    assert "'bad.yml'" in refused.value.message and why in refused.value.message
    assert ("'ltc.yml'" in refused.value.message) is ("same id" in why)  # both files of the same id are named
    assert_nothing_deployed(bots, client)


@pytest.mark.parametrize("call", ["deploy", "preview"])
async def test_controllers_without_an_id_are_not_the_same_one(bots, client, call):
    """The engine gives each of them an id of its own."""
    for name in ("one.yml", "two.yml"):
        (bots / "conf/controllers" / name).write_text(TYPE + CONTROLLER, encoding="utf-8")
    write_script(bots, ["one.yml", "two.yml"])

    await deploy_or_preview(call, bots, client, ["one.yml", "two.yml"])

    assert client.containers.create.called is (call == "deploy")


@pytest.mark.parametrize("call", ["deploy", "preview"])
@pytest.mark.parametrize("first, second", [("''", "''"), ("' '", "'   '"), ("", "''")], ids=["empty", "blank", "null_and_empty"])
async def test_two_blank_ids_are_the_same_one(bots, client, call, first, second):
    """Such an id is there, so the engine gives the controller no other one."""
    for name, controller_id in (("one.yml", first), ("two.yml", second)):
        (bots / "conf/controllers" / name).write_text(f"id: {controller_id}\n{TYPE}{CONTROLLER}", encoding="utf-8")
    write_script(bots, ["one.yml", "two.yml"])

    with pytest.raises(ResumeError) as refused:
        await deploy_or_preview(call, bots, client, ["one.yml", "two.yml"])

    assert refused.value.reason is ResumeAbortReason.CONTROLLER_CONFIG_INVALID
    assert "'one.yml'" in refused.value.message and "'two.yml'" in refused.value.message
    assert_nothing_deployed(bots, client)


@pytest.mark.parametrize("call", ["deploy", "preview"])
@pytest.mark.parametrize("content", [
    f"id: own\nresume_mode: latest\n{TYPE}controller_name: [\n",
    f"id: own\nresume_mode: [latest\n{TYPE}{CONTROLLER}",
    f"id: own\nresume_mode: sometimes\n{CONTROLLER}",
], ids=["broken_elsewhere", "broken_flag", "unknown_flag_and_no_type"])
async def test_a_resume_mode_that_cannot_be_used_keeps_its_own_reason(bots, client, call, content):
    """Whoever calls the API goes by that reason. The other refusals of a controller file came later."""
    (bots / "conf/controllers/bad.yml").write_text(content, encoding="utf-8")
    write_script(bots, ["ltc.yml", "bad.yml"])

    with pytest.raises(ResumeError) as refused:
        await deploy_or_preview(call, bots, client, ["ltc.yml", "bad.yml"])

    assert refused.value.reason is ResumeAbortReason.RESUME_FLAG_INVALID
    assert "'bad.yml'" in refused.value.message
    assert_nothing_deployed(bots, client)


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


@pytest.mark.parametrize("fails_at", ["script_config", "second_controller", "container"])
async def test_a_failure_of_the_route_leaves_a_script_config_only_with_its_instance(
        bots, client, monkeypatch, fails_at):
    if fails_at == "script_config":
        def half_a_dump(data, stream, **kwargs):
            stream.write("controllers_config:")
            raise OSError("disk full")

        monkeypatch.setattr(yaml, "dump", half_a_dump)
    elif fails_at == "second_controller":
        break_the_second_copy(monkeypatch)
    else:
        client.containers.create.side_effect = RuntimeError("no answer from the daemon")
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    with pytest.raises(HTTPException) as failed:
        await deploy_v2_controllers(
            deployment(instance_name="LADDER_BOT", script_config=None),
            docker_manager=make_service(client), bots_manager=bots_manager)

    assert failed.value.status_code == 500
    instances = os.listdir(bots / "instances")
    scripts = [name for name in os.listdir(bots / "conf/scripts") if name != SCRIPT]
    assert (bots / "conf/scripts" / SCRIPT).is_file()
    if fails_at == "container":
        # The instance has its name, and Docker may have created its container after all.
        assert len(instances) == 1 and scripts == [f"{instances[0]}.yml"]
    else:
        assert (instances, scripts) == ([], [])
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
