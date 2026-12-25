"""API-3.1: a bot starts only behind the VPN, and only from its own image.

The real deployment, the real routes and the real application run here. Only the Docker daemon is a stand-in: ``FakeDocker``
keeps containers and images, and it writes down every call that changes something. So ``daemon.changes == []`` means that
nothing was created, started, stopped, removed or pulled.
"""
import copy
import logging
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from docker.errors import DockerException, ImageNotFound, NotFound
from fastapi import HTTPException
from fastapi.testclient import TestClient
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ReadTimeout

import main
from config import settings
from docker_stand_in import API_ID, VPN_ID, VPN_NAME
from models import DockerImage, V2ScriptDeployment
from routers.bot_orchestration import deploy_v2_controllers, deploy_v2_script, fs_util
from routers.docker import pull_image, remove_container, start_container
from services import docker_service, gateway_service
from services.docker_service import DockerService
from services.gateway_service import GatewayService
from services.resume_service import ResumeError
from services.self_upgrade import SelfUpgradeService
from test_docker_service_deploy import (  # the real folder tree and request
    NAME,
    SCRIPT,
    bots,  # noqa: F401  (pytest fixture)
    client_config,
    deployment,
    make_service,
)

COMMIT = "0123456789abcdef0123456789abcdef01234567"
IMAGE = f"hummingbot-nonkyc:{COMMIT}"
IN_THE_VPN = f"container:{VPN_ID}"
IN_ANOTHER_CONTAINER = f"container:{'ab' * 32}"
# What docker-py raises, with the socket and the API version in it.
DAEMON_ERROR = DockerException("500 Server Error for http+docker://localhost/v1.55/containers/json")
AS_ASKED = object()
WAYS = ["service", "controllers_route", "script_route"]


class FakeContainer:
    """``attrs`` is what was read last. ``status`` and ``network_mode`` are what the daemon knows."""

    def __init__(self, daemon, name, container_id, network_mode, status):
        self.daemon, self.name, self.id = daemon, name, container_id
        self.status, self.network_mode = status, network_mode
        self.attrs = {"Id": container_id, "State": {"Status": status}, "HostConfig": {"NetworkMode": network_mode}}

    def start(self):
        """Until it is started, a container shows the network that was asked for."""
        self.daemon.change("start", self.name)
        self.status = "running"
        if self.daemon.comes_up_in is not AS_ASKED:
            self.network_mode = self.daemon.comes_up_in
        self.daemon.fail("answer_of_start")

    def reload(self):
        """Only this shows how the container really came up."""
        self.daemon.fail("reload")
        self.attrs["State"]["Status"] = self.status
        self.attrs["HostConfig"]["NetworkMode"] = self.network_mode

    def stop(self, timeout=10):
        self.daemon.change("stop", self.name, timeout)

    def remove(self, force=False):
        self.daemon.change("remove", self.name, force)
        del self.daemon.by_name[self.name]


class FakeDocker:
    """A daemon with a VPN container that runs, and with the bot's image."""

    def __init__(self):
        self.changes = []
        self.errors = {}  # call -> what it raises
        self.comes_up_in = AS_ASKED
        self.created_with = None
        self.images_here = {IMAGE}
        self.by_name = {}
        self.vpn = self.add(VPN_NAME, "bridge", VPN_ID, "running")
        # Docker lists the mounts of every container. The bots/ folder of the API is not among those of the VPN container.
        self.vpn.attrs["Mounts"] = [{"Type": "volume", "Source": "/volumes/vpn", "Destination": "/vpn"}]
        # The API's own container. It is found by the name that the API has for itself, and by no other.
        self.api = FakeContainer(self, "stack-api", API_ID, IN_THE_VPN, "running")
        self.containers = SimpleNamespace(get=self._get, create=self._create, run=self._run)
        self.images = SimpleNamespace(get=self._get_image, pull=self._pull)

    def add(self, name, network_mode, container_id="c0" * 32, status="exited"):
        self.by_name[name] = FakeContainer(self, name, container_id, network_mode, status)
        return self.by_name[name]

    def fail(self, call):
        if call in self.errors:
            raise self.errors[call]

    def change(self, *what):
        self.changes.append(what)
        self.fail(what[0])

    def _get(self, name):
        """Like Docker: the container of that name, or else the one whose id is that or begins with it."""
        if name in (VPN_NAME, VPN_ID):
            self.fail("get_the_vpn")
        if name == docker_service._self_container_id():
            self.fail("get_the_api")
            return self.api
        if name in self.by_name:
            return self.by_name[name]
        for container in self.by_name.values():
            if container.id.startswith(name):
                return container
        raise NotFound(f"no such container: {name}")

    def _create(self, **kwargs):
        self.change("create", kwargs["name"])
        if kwargs["image"] not in self.images_here:
            raise ImageNotFound(f"no such image: {kwargs['image']}")
        self.created_with = kwargs
        return self.add(kwargs["name"], kwargs["network_mode"], "b0" * 32, "created")

    def _run(self, **kwargs):
        self.change("run", kwargs["name"])
        raise AssertionError("containers.run() pulls an image that is not there")

    def _get_image(self, name):
        self.fail("get_the_image")
        if name not in self.images_here:
            raise ImageNotFound(f"no such image: {name}")
        return SimpleNamespace(id="sha256:1", tags=[name])

    def _pull(self, name, **kwargs):
        self.change("pull", name)


@pytest.fixture
def daemon():
    return FakeDocker()


@pytest.fixture(autouse=True)
def bot_settings(monkeypatch):
    monkeypatch.setenv("DOCKER_BOT_NETWORK_MODE", f"container:{VPN_NAME}")
    monkeypatch.setenv("DOCKER_BOT_IMAGE", IMAGE)


@pytest.fixture
def written(monkeypatch):
    """Every start of writing a deployment: a YAML file, or the staging folder. A failed deployment removes both again, so a
    look at the disk afterwards does not show it."""
    calls = []
    for owner, name in ((fs_util, "dump_dict_to_yaml"), (DockerService, "_create_staging_dir")):
        def recorded(*args, real=getattr(owner, name), name=name, **kwargs):
            calls.append(name)
            return real(*args, **kwargs)

        monkeypatch.setattr(owner, name, recorded)
    return calls


def set_env(monkeypatch, name, value):
    if value is None:
        monkeypatch.delenv(name)
    else:
        monkeypatch.setenv(name, value)


async def deploy(way, daemon, bots_manager=None, **overrides):
    service = make_service(daemon)
    bots_manager = bots_manager or MagicMock(create_bot_run=AsyncMock())
    if way == "service":
        return await service.create_hummingbot_instance(deployment(**overrides))
    if way == "controllers_route":
        return await deploy_v2_controllers(
            deployment(instance_name="LADDER_BOT", script_config=None, **overrides),
            docker_manager=service, bots_manager=bots_manager)
    return await deploy_v2_script(
        V2ScriptDeployment(
            instance_name="LADDER_BOT", credentials_profile="master_account", script_config=SCRIPT, **overrides),
        docker_manager=service, bots_manager=bots_manager)


async def refusal_of(way, daemon, **overrides):
    """``(reason, message)`` of a deployment that is refused. A route answers 409, and no run is recorded."""
    bots_manager = MagicMock(create_bot_run=AsyncMock())
    with pytest.raises((ResumeError, HTTPException)) as refused:
        await deploy(way, daemon, bots_manager, **overrides)
    bots_manager.create_bot_run.assert_not_awaited()
    if way == "service":
        return refused.value.reason.value, refused.value.message
    assert refused.value.status_code == 409
    return refused.value.detail["reason"], refused.value.detail["detail"]


def assert_nothing_happened(bots, daemon, written):  # noqa: F811
    assert written == []
    assert daemon.changes == []
    assert os.listdir(bots / "instances") == []
    assert os.listdir(bots / "conf/scripts") == [SCRIPT]


# ---------------------------------------------------------------------------
# A start in the VPN
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("way", WAYS)
async def test_a_bot_starts_in_the_vpn(bots, daemon, written, monkeypatch, way):  # noqa: F811
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "stack")
    monkeypatch.delenv("COMPOSE_SERVICE_PREFIX", raising=False)
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    response = await deploy(way, daemon, bots_manager)

    assert response["success"] is True
    given = daemon.created_with
    name = given["name"]
    assert daemon.changes == [("create", name), ("start", name)]
    # The id: a name could mean another container by the time the bot is created.
    assert given["network_mode"] == IN_THE_VPN
    assert given["image"] == IMAGE
    assert given["security_opt"] == ["no-new-privileges"]
    assert given["labels"] == {
        "autoheal": "true", "com.docker.compose.project": "stack", "com.docker.compose.service": f"hummingbot-bot-{name}",
        "com.docker.compose.container-number": "1", "com.docker.compose.oneoff": "False"}
    # Nothing that widens its rights or its network, and nothing that needs a trial with a real bot first.
    assert not {"cap_add", "privileged", "devices", "network", "ports", "cap_drop", "read_only"} & set(given)
    if way != "service":
        run = bots_manager.create_bot_run.await_args.kwargs
        assert (run["image_version"], run["deployment_config"]["image"]) == (IMAGE, IMAGE)
    # The record that the refusals below rely on does see a deployment.
    assert written == ["dump_dict_to_yaml"] * (way == "controllers_route") + ["_create_staging_dir", "dump_dict_to_yaml"]


@pytest.mark.parametrize("health", [{}, {"Health": None}, {"Health": {"Status": "none"}}, {"Health": {"Status": "healthy"}}],
                         ids=["no_check", "null", "none", "healthy"])
@pytest.mark.parametrize("named_by", [VPN_NAME, VPN_ID], ids=["name", "id"])
async def test_a_vpn_container_that_is_ready(bots, daemon, monkeypatch, named_by, health):  # noqa: F811
    monkeypatch.setenv("DOCKER_BOT_NETWORK_MODE", f"container:{named_by}")
    daemon.vpn.attrs["State"].update(health)

    assert (await deploy("service", daemon))["success"] is True
    assert daemon.created_with["network_mode"] == IN_THE_VPN


# ---------------------------------------------------------------------------
# Refused without the VPN
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("value", [
    None, "", "host", "bridge", "none", "default", "stack_default", VPN_NAME, "container", "container:", "container: ",
    f"container:{VPN_NAME},host", f"service:{VPN_NAME}", f"Container:{VPN_NAME}", f" container:{VPN_NAME}"])
async def test_no_other_network_is_accepted(bots, daemon, written, monkeypatch, way, value):  # noqa: F811
    set_env(monkeypatch, "DOCKER_BOT_NETWORK_MODE", value)

    reason, message = await refusal_of(way, daemon)

    assert reason == "VPN_NOT_READY"
    assert "DOCKER_BOT_NETWORK_MODE" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("state, why", [
    (None, "does not exist"),
    ({"Status": "exited"}, "does not run (status: exited)"),
    ({"Status": "created"}, "does not run (status: created)"),
    ({"Status": "paused"}, "does not run (status: paused)"),
    ({"Status": "restarting"}, "does not run (status: restarting)"),
    ({"Status": "exited", "Health": {"Status": "healthy"}}, "does not run (status: exited)"),
    ({"Status": "running", "Health": {"Status": "starting"}}, "is not healthy (health: starting)"),
    ({"Status": "running", "Health": {"Status": "unhealthy"}}, "is not healthy (health: unhealthy)"),
    ({"Status": "running", "Health": {"Status": ""}}, "is not healthy (health: )"),
    ({"Status": "running", "Health": {"FailingStreak": 0}}, "could not be checked"),
    ({"Status": "running", "Health": {}}, "could not be checked"),
    ({}, "could not be checked"),
], ids=["gone", "exited", "created", "paused", "restarting", "exited_healthy", "starting", "unhealthy", "empty_health",
        "unreadable_health", "health_without_a_word", "unreadable"])
async def test_a_vpn_container_that_is_not_ready(bots, daemon, written, way, state, why):  # noqa: F811
    if state is None:
        del daemon.by_name[VPN_NAME]
    else:
        daemon.vpn.attrs["State"] = state

    reason, message = await refusal_of(way, daemon)

    assert reason == "VPN_NOT_READY"
    assert why in message and f"'{VPN_NAME}'" in message and "DOCKER_BOT_NETWORK_MODE" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("error", [DAEMON_ERROR, ReadTimeout("no answer")], ids=["error", "no_answer"])
async def test_a_daemon_that_does_not_answer_for_the_vpn(bots, daemon, written, way, error):  # noqa: F811
    daemon.errors["get_the_vpn"] = error

    reason, message = await refusal_of(way, daemon)

    assert reason == "VPN_NOT_READY"
    assert "could not be checked" in message and "http+docker" not in message
    assert_nothing_happened(bots, daemon, written)


A_CHECK = ["CMD", "ask-the-tunnel"]


@pytest.mark.parametrize("check, state, ready", [
    (A_CHECK, {"Health": {"Status": "healthy"}}, True),
    (["NONE"], {}, True),
    ([], {}, True),
    (A_CHECK, {}, False),
    (A_CHECK, {"Health": None}, False),
    (A_CHECK, {"Health": {"Status": "none"}}, False),
], ids=["healthy", "switched_off", "no_check", "no_report", "null_report", "report_of_no_check"])
async def test_a_health_check_that_reports_nothing_is_not_healthy(bots, daemon, written, check, state, ready):  # noqa: F811
    daemon.vpn.attrs["Config"] = {"Healthcheck": {"Test": check}}
    daemon.vpn.attrs["State"].update(state)

    if ready:
        assert (await deploy("service", daemon))["success"] is True
        return
    reason, message = await refusal_of("service", daemon)
    assert reason == "VPN_NOT_READY"
    assert "is not healthy (health: none)" in message
    assert_nothing_happened(bots, daemon, written)


def after_staging(monkeypatch, happens):
    """``happens`` runs when the bot is staged completely and has not got its name yet."""
    real = DockerService._stage_instance

    async def staged(self, *args):
        result = await real(self, *args)
        happens()
        return result

    monkeypatch.setattr(DockerService, "_stage_instance", staged)


def replace_the_vpn(daemon):
    """As Docker Compose does it: the old container gets another name first, and the new one runs under the known name."""
    old = daemon.by_name.pop(VPN_NAME)
    old.name = f"old_{VPN_NAME}"
    daemon.by_name[old.name] = old
    daemon.add(VPN_NAME, "bridge", "4d" * 32, "running")


VPN_FAILS = {
    "gone": (lambda daemon: daemon.by_name.pop(VPN_NAME), "does not exist"),
    "stopped": (lambda daemon: daemon.vpn.attrs["State"].update(Status="exited"), "does not run"),
    "unhealthy": (lambda daemon: daemon.vpn.attrs["State"].update(Health={"Status": "unhealthy"}), "is not healthy"),
    "no_answer": (lambda daemon: daemon.errors.update(get_the_vpn=DAEMON_ERROR), "could not be checked"),
}


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("happens, why", VPN_FAILS.values(), ids=VPN_FAILS)
async def test_a_vpn_container_that_fails_while_the_bot_is_staged(bots, daemon, monkeypatch, way, happens, why):  # noqa: F811
    """A resume can take long. The answer from before it is an old one by then."""
    after_staging(monkeypatch, lambda: happens(daemon))

    reason, message = await refusal_of(way, daemon)

    assert reason == "VPN_NOT_READY"
    assert why in message
    assert daemon.changes == []
    assert os.listdir(bots / "instances") == []  # neither the bot nor its staging folder
    assert os.listdir(bots / "conf/scripts") == [SCRIPT]


async def test_a_vpn_container_that_is_replaced_while_the_bot_is_staged(bots, daemon, monkeypatch):  # noqa: F811
    """The API itself is still in the network of the old one, so nothing tells that the new one is the VPN."""
    after_staging(monkeypatch, lambda: replace_the_vpn(daemon))

    reason, message = await refusal_of("service", daemon)

    assert reason == "VPN_NOT_READY"
    assert "is in the network of another container" in message
    assert daemon.changes == []
    assert os.listdir(bots / "instances") == []


# ---------------------------------------------------------------------------
# The VPN container is the one in whose network the API itself is
# ---------------------------------------------------------------------------

def the_api_gives(error):
    return lambda daemon: daemon.errors.update(get_the_api=error)


def the_api_is_in(network):
    return lambda daemon: daemon.api.attrs["HostConfig"].update(NetworkMode=network)


def the_api_is_in_a_container_that_runs(daemon):
    daemon.add("a-stranger", "bridge", "ab" * 32, "running")
    the_api_is_in(IN_ANOTHER_CONTAINER)(daemon)


def the_api_is_taken_for_the_vpn(daemon):
    """In the network of another container a process has the host name of that one, and with it the wrong id for itself."""
    daemon.api = daemon.vpn


API_NOT_IN_THE_VPN = {
    "not_found": (the_api_gives(NotFound("no such container")), "own container was not found"),
    "error": (the_api_gives(DAEMON_ERROR), "own container could not be checked"),
    "no_answer": (the_api_gives(RequestsConnectionError("no answer")), "own container could not be checked"),
    "unreadable": (lambda daemon: daemon.api.attrs.clear(), "own container could not be checked"),
    "host": (the_api_is_in("host"), "is not in the network of another container"),
    "a_network_of_the_stack": (the_api_is_in("stack_default"), "is not in the network of another container"),
    "no_network_named": (the_api_is_in(None), "is not in the network of another container"),
    "another_container": (the_api_is_in_a_container_that_runs, "is in the network of another container"),
    "a_container_that_is_gone": (the_api_is_in(IN_ANOTHER_CONTAINER), "does not exist any more"),
    "taken_for_the_vpn": (the_api_is_taken_for_the_vpn, "HOSTNAME"),
}


@pytest.mark.parametrize("way", [*WAYS, "start_again"])
@pytest.mark.parametrize("happens, why", API_NOT_IN_THE_VPN.values(), ids=API_NOT_IN_THE_VPN)
async def test_no_bot_starts_when_the_api_is_not_known_to_be_in_the_same_network(
        bots, daemon, written, way, happens, why):  # noqa: F811
    """The setting names a container that runs, but nothing says that it is the VPN."""
    happens(daemon)

    if way == "start_again":
        (bots / "instances" / NAME).mkdir()
        daemon.add(NAME, IN_THE_VPN)
        with pytest.raises(HTTPException) as refused:
            await start_container(NAME, make_service(daemon))
        assert refused.value.status_code == 409
        message = refused.value.detail
        assert daemon.changes == []
    else:
        reason, message = await refusal_of(way, daemon)
        assert reason == "VPN_NOT_READY"
        assert_nothing_happened(bots, daemon, written)
    assert why in message and "DOCKER_BOT_NETWORK_MODE" in message and "http+docker" not in message


async def test_a_setting_that_names_another_container_than_the_one_of_the_api(bots, daemon, written, monkeypatch):  # noqa: F811
    """That one runs as well. A bot in its network would trade past the VPN."""
    daemon.add("a-stranger", "bridge", "ab" * 32, "running")
    monkeypatch.setenv("DOCKER_BOT_NETWORK_MODE", "container:a-stranger")

    reason, message = await refusal_of("controllers_route", daemon)

    assert reason == "VPN_NOT_READY"
    assert "'a-stranger'" in message and "is in the network of another container" in message
    assert_nothing_happened(bots, daemon, written)


async def test_an_api_that_does_not_know_its_own_container_starts_no_bot(bots, daemon, written, monkeypatch):  # noqa: F811
    monkeypatch.setattr(docker_service, "_self_container_id", lambda: None)

    reason, message = await refusal_of("service", daemon)

    assert reason == "VPN_NOT_READY"
    assert "does not know which container is its own" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("joined_by", [VPN_ID, VPN_NAME, VPN_ID[:12]], ids=["id", "name", "short_id"])
async def test_the_api_can_have_joined_the_vpn_by_its_name(bots, daemon, joined_by):  # noqa: F811
    """What counts is the id of the container that Docker gives for it."""
    the_api_is_in(f"container:{joined_by}")(daemon)
    (bots / "instances" / "stopped-bot").mkdir()
    daemon.add("stopped-bot", IN_THE_VPN)

    assert (await deploy("service", daemon))["success"] is True
    assert daemon.created_with["network_mode"] == IN_THE_VPN
    assert (await start_container("stopped-bot", make_service(daemon)))["success"] is True


async def test_an_api_that_leaves_the_vpn_while_the_bot_is_created(bots, daemon):  # noqa: F811
    """This is asked again right before the start, like the state of the VPN container."""
    while_created(daemon, the_api_is_in("host"))

    reason, message = await refusal_of("service", daemon)

    assert reason == "VPN_NOT_READY"
    assert "is not in the network of another container" in message and "was not started" in message
    assert daemon.changes == [("create", NAME), ("remove", NAME, True)]


def while_created(daemon, happens):
    """``happens`` runs before Docker answers that the bot is created."""
    create = daemon.containers.create

    def slowly(**kwargs):
        container = create(**kwargs)
        happens(daemon)
        return container

    daemon.containers.create = slowly


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("happens, why", [*VPN_FAILS.values(), (replace_the_vpn, "was replaced")], ids=[*VPN_FAILS, "replaced"])
async def test_a_vpn_container_that_fails_while_the_bot_is_created(bots, daemon, way, happens, why):  # noqa: F811
    """Docker can take long to create a container. The bot is never started, and only its folder stays."""
    while_created(daemon, happens)

    reason, message = await refusal_of(way, daemon)

    assert reason == "VPN_NOT_READY"
    assert why in message and "was not started, and its container was removed" in message
    name = daemon.created_with["name"]
    assert daemon.changes == [("create", name), ("remove", name, True)]
    assert name not in daemon.by_name
    assert os.listdir(bots / "instances") == [name]


async def test_a_bot_that_is_not_started_and_cannot_be_removed_is_reported(bots, daemon):  # noqa: F811
    while_created(daemon, VPN_FAILS["unhealthy"][0])
    daemon.errors["remove"] = DAEMON_ERROR

    reason, message = await refusal_of("controllers_route", daemon)

    assert reason == "VPN_NOT_READY"
    assert "was not started, but its container could not be removed" in message and "http+docker" not in message
    assert [what[0] for what in daemon.changes] == ["create", "remove"]


# ---------------------------------------------------------------------------
# The new container is read back
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("network", ["host", "bridge", "default", "", None, IN_ANOTHER_CONTAINER])
async def test_a_bot_that_comes_up_elsewhere_is_stopped_and_removed(bots, daemon, way, network):  # noqa: F811
    daemon.comes_up_in = network

    reason, message = await refusal_of(way, daemon)

    assert reason == "BOT_OUTSIDE_VPN"
    assert "stopped and removed" in message
    name = daemon.created_with["name"]
    assert daemon.changes == [("create", name), ("start", name), ("stop", name, 0), ("remove", name, True)]
    assert list(daemon.by_name) == [VPN_NAME]


@pytest.mark.parametrize("error", [DAEMON_ERROR, ReadTimeout("no answer")], ids=["error", "no_answer"])
async def test_a_bot_whose_network_cannot_be_read_is_removed_as_well(bots, daemon, error):  # noqa: F811
    daemon.errors["reload"] = error

    reason, message = await refusal_of("controllers_route", daemon)

    assert reason == "BOT_OUTSIDE_VPN"
    assert "stopped and removed" in message and "http+docker" not in message
    assert list(daemon.by_name) == [VPN_NAME]


@pytest.mark.parametrize("call, error, stays", [
    ("stop", DAEMON_ERROR, False), ("remove", NotFound("gone"), False), ("remove", DAEMON_ERROR, True),
], ids=["stop_fails", "gone_already", "removal_fails"])
async def test_a_removal_that_fails_is_never_reported_as_done(bots, daemon, caplog, call, error, stays):  # noqa: F811
    daemon.comes_up_in = "host"
    daemon.errors[call] = error

    with caplog.at_level(logging.CRITICAL):
        _, message = await refusal_of("service", daemon)

    # A stop that fails does not keep the bot: it is still removed by force.
    assert daemon.changes[2:] == [("stop", NAME, 0), ("remove", NAME, True)]
    assert ("could NOT be removed and may still run" in message) is stays
    assert ("was stopped and removed" in message) is not stays
    assert "on the exchange" in message  # it can have placed an order before it was stopped
    assert any(record.levelno == logging.CRITICAL for record in caplog.records) is stays


async def test_a_start_that_fails_leaves_no_container(bots, daemon):  # noqa: F811
    daemon.errors["start"] = DAEMON_ERROR

    response = await deploy("service", daemon)

    assert response["success"] is False
    assert "stopped and removed" in response["message"]
    assert daemon.changes == [("create", NAME), ("start", NAME), ("stop", NAME, 0), ("remove", NAME, True)]


@pytest.mark.parametrize("way", WAYS)
async def test_a_start_without_an_answer_leaves_no_container(bots, daemon, way):  # noqa: F811
    """Docker shows that the bot does not run. A route answers 500, and the caller learns what came of the container."""
    daemon.errors["start"] = ReadTimeout("no answer")
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    with pytest.raises((RuntimeError, HTTPException)) as failed:
        await deploy(way, daemon, bots_manager)

    if way == "service":
        message = str(failed.value)
    else:
        assert failed.value.status_code == 500
        message = failed.value.detail
    assert "no answer" in message and "stopped and removed" in message and "on the exchange" in message
    name = daemon.created_with["name"]
    assert daemon.changes[2:] == [("stop", name, 0), ("remove", name, True)]
    bots_manager.create_bot_run.assert_not_awaited()


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("error", [DAEMON_ERROR, ReadTimeout("no answer")], ids=["error", "no_answer"])
async def test_a_bot_that_runs_in_the_vpn_is_kept_when_the_answer_to_its_start_is_lost(bots, daemon, way, error):  # noqa: F811
    """It trades by then. To remove it would leave its orders on the exchange, and no run would tell of them."""
    daemon.errors["answer_of_start"] = error
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    response = await deploy(way, daemon, bots_manager)

    assert response["success"] is True
    name = daemon.created_with["name"]
    assert daemon.changes == [("create", name), ("start", name)]
    assert sorted(daemon.by_name) == sorted([VPN_NAME, name])
    if way != "service":
        bots_manager.create_bot_run.assert_awaited_once()


@pytest.mark.parametrize("seen", ["elsewhere", "not_at_all"])
async def test_a_bot_that_is_not_seen_in_the_vpn_goes_also_when_the_answer_to_its_start_is_lost(bots, daemon, seen):  # noqa: F811
    daemon.errors["answer_of_start"] = ReadTimeout("no answer")
    if seen == "elsewhere":
        daemon.comes_up_in = "host"
    else:
        daemon.errors["reload"] = ReadTimeout("no answer")

    reason, message = await refusal_of("controllers_route", daemon)

    assert reason == "BOT_OUTSIDE_VPN"
    assert "stopped and removed" in message and "on the exchange" in message
    assert list(daemon.by_name) == [VPN_NAME]


# ---------------------------------------------------------------------------
# The image
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("requested", [None, IMAGE], ids=["none_requested", "one_requested"])
@pytest.mark.parametrize("value", [None, "", " "], ids=["missing", "empty", "blank"])
async def test_without_the_setting_no_image_is_accepted(
        bots, daemon, written, monkeypatch, way, value, requested):  # noqa: F811
    """There is no public image to fall back to, and nothing that a requested one could be compared with."""
    set_env(monkeypatch, "DOCKER_BOT_IMAGE", value)

    reason, message = await refusal_of(way, daemon, image=requested)

    assert reason == "BOT_IMAGE_REFUSED"
    assert "DOCKER_BOT_IMAGE" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("requested", [
    "hummingbot/hummingbot:latest", f"hummingbot-nonkyc-evil:{COMMIT}", f"hummingbot-nonkyc/evil:{COMMIT}",
    f"evil/hummingbot-nonkyc:{COMMIT}", f"registry.example:5000/hummingbot-nonkyc:{COMMIT}",
    f"docker.io/hummingbot-nonkyc:{COMMIT}", f"hummingbot-nonkyc:1:{COMMIT}", "hummingbot", "sha256:1"])
async def test_an_image_of_another_repository_is_refused(bots, daemon, written, way, requested):  # noqa: F811
    daemon.images_here.add(requested)  # it is there, so only its name can refuse it

    reason, message = await refusal_of(way, daemon, image=requested)

    assert reason == "BOT_IMAGE_REFUSED"
    assert f"'{requested}'" in message and "DOCKER_BOT_IMAGE" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("requested, allowed", [
    (None, True), ("registry.example/hummingbot-nonkyc:2", True),
    ("docker.io/registry.example/hummingbot-nonkyc:1", False), ("hummingbot-nonkyc:1", False)])
async def test_the_registry_is_part_of_the_repository(bots, daemon, written, monkeypatch, requested, allowed):  # noqa: F811
    """With ``docker.io/`` in front, the same words name an image of Docker Hub and not one of that registry."""
    setting = "registry.example/hummingbot-nonkyc:1"
    monkeypatch.setenv("DOCKER_BOT_IMAGE", setting)
    daemon.images_here = {setting, requested}

    if allowed:
        assert (await deploy("service", daemon, image=requested))["success"] is True
        assert daemon.created_with["image"] == (requested or setting)
        return
    reason, _ = await refusal_of("service", daemon, image=requested)
    assert reason == "BOT_IMAGE_REFUSED"
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("requested", ["hummingbot-nonkyc:another-commit", f"hummingbot-nonkyc@sha256:{'cd' * 32}"])
async def test_another_image_of_the_same_repository_is_used_and_recorded(bots, daemon, requested):  # noqa: F811
    daemon.images_here = {requested}  # the image of the setting is not there, and nobody asked for it
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    assert (await deploy("script_route", daemon, bots_manager, image=requested))["success"] is True

    assert daemon.created_with["image"] == requested
    assert bots_manager.create_bot_run.await_args.kwargs["image_version"] == requested


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("requested", [None, "hummingbot-nonkyc:another-commit"], ids=["of_the_setting", "requested"])
async def test_an_image_that_is_not_there_is_refused_and_never_pulled(bots, daemon, written, way, requested):  # noqa: F811
    daemon.images_here = {IMAGE} if requested else set()  # the image of the setting does not stand in for another

    reason, message = await refusal_of(way, daemon, image=requested)

    assert reason == "BOT_IMAGE_REFUSED"
    assert f"'{requested or IMAGE}' is not on this machine" in message
    assert_nothing_happened(bots, daemon, written)


async def test_an_image_that_disappears_before_the_start_is_not_pulled(bots, daemon):  # noqa: F811
    daemon.errors["create"] = ImageNotFound("no such image")

    response = await deploy("service", daemon)

    assert response["success"] is False
    assert daemon.changes == [("create", NAME)]


async def test_a_daemon_that_does_not_answer_for_the_image(bots, daemon, written):  # noqa: F811
    daemon.errors["get_the_image"] = DAEMON_ERROR

    reason, message = await refusal_of("controllers_route", daemon)

    assert reason == "BOT_IMAGE_REFUSED"
    assert "http+docker" not in message
    assert_nothing_happened(bots, daemon, written)


class AtOnce:
    """A thread whose work is done when ``start`` returns, so that a pull in the background cannot come too late."""

    def __init__(self, target, args, daemon):
        self.start = lambda: target(*args)


OF_A_REGISTRY = "registry.example/hummingbot-nonkyc:1"


@pytest.mark.parametrize("setting, name, pulled", [
    (IMAGE, IMAGE, False), (IMAGE, "hummingbot-nonkyc", False), (IMAGE, "hummingbot-nonkyc:another-commit", False),
    (IMAGE, f"hummingbot-nonkyc@sha256:{'cd' * 32}", False), (IMAGE, "docker.io/hummingbot-nonkyc:1", False),
    (IMAGE, "docker.io/library/hummingbot-nonkyc:1", False), (IMAGE, "index.docker.io/library/hummingbot-nonkyc:1", False),
    (IMAGE, "postgres:16", True), (IMAGE, "hummingbot-nonkyc-tools:1", True), (IMAGE, OF_A_REGISTRY, True),
    ("docker.io/library/hummingbot-nonkyc:1", "hummingbot-nonkyc:2", False),
    ("owner/hummingbot-nonkyc:1", "index.docker.io/owner/hummingbot-nonkyc:2", False),
    ("owner/hummingbot-nonkyc:1", "hummingbot-nonkyc:1", True),
    (OF_A_REGISTRY, "registry.example/hummingbot-nonkyc:2", False), (OF_A_REGISTRY, "hummingbot-nonkyc:1", True),
    # An image of Docker Hub again, whose path only looks like that registry.
    (OF_A_REGISTRY, f"docker.io/{OF_A_REGISTRY}", True),
    ("localhost:5000/hummingbot-nonkyc:1", "localhost:5000/hummingbot-nonkyc", False),
    ("localhost/hummingbot-nonkyc:1", "docker.io/localhost/hummingbot-nonkyc:1", True)])
async def test_the_route_that_pulls_images_never_pulls_one_for_a_bot(daemon, monkeypatch, setting, name, pulled):
    """Docker would fetch it past the VPN, and a deployment would then find it on the machine."""
    monkeypatch.setenv("DOCKER_BOT_IMAGE", setting)
    monkeypatch.setattr(docker_service, "threading", SimpleNamespace(Thread=AtOnce))
    service = make_service(daemon)
    service._pull_status = {}

    if pulled:
        assert (await pull_image(DockerImage(image_name=name), service))["status"] == "started"
        assert daemon.changes == [("pull", name)]
        return
    with pytest.raises(HTTPException) as refused:
        await pull_image(DockerImage(image_name=name), service)
    assert refused.value.status_code == 409
    assert "DOCKER_BOT_IMAGE" in refused.value.detail
    assert daemon.changes == []
    assert service._pull_status == {}


# ---------------------------------------------------------------------------
# A stopped bot is started again
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("network, starts", [
    (IN_THE_VPN, True), (f"container:{VPN_NAME}", False),
    ("host", False), ("bridge", False), (None, False), (IN_ANOTHER_CONTAINER, False),
], ids=["vpn", "vpn_by_name", "host", "bridge", "unknown", "an_earlier_vpn"])
async def test_a_stopped_bot_starts_again_only_in_the_vpn(bots, daemon, network, starts):  # noqa: F811
    (bots / "instances" / NAME).mkdir()
    daemon.add(NAME, network)

    if starts:
        assert (await start_container(NAME, make_service(daemon)))["success"] is True
        assert daemon.changes == [("start", NAME)]
        return
    with pytest.raises(HTTPException) as refused:
        await start_container(NAME, make_service(daemon))
    assert refused.value.status_code == 409
    assert "Deploy it again" in refused.value.detail
    assert daemon.changes == []


@pytest.mark.parametrize("missing", ["setting", "vpn"])
async def test_a_stopped_bot_does_not_start_without_the_vpn(bots, daemon, monkeypatch, missing):  # noqa: F811
    (bots / "instances" / NAME).mkdir()
    daemon.add(NAME, IN_THE_VPN)
    if missing == "setting":
        monkeypatch.delenv("DOCKER_BOT_NETWORK_MODE")
    else:
        daemon.vpn.attrs["State"]["Status"] = "exited"

    with pytest.raises(HTTPException) as refused:
        await start_container(NAME, make_service(daemon))

    assert refused.value.status_code == 409
    assert "DOCKER_BOT_NETWORK_MODE" in refused.value.detail
    assert daemon.changes == []


@pytest.mark.parametrize("named_by", [VPN_NAME, VPN_ID], ids=["setting_has_the_name", "setting_has_the_id"])
@pytest.mark.parametrize("happens", [lambda daemon: None, replace_the_vpn, VPN_FAILS["gone"][0], VPN_FAILS["no_answer"][0]],
                         ids=["nothing", "replaced", "gone", "no_answer"])
async def test_a_stopped_bot_bound_to_the_name_of_the_vpn_is_never_started(
        bots, daemon, monkeypatch, named_by, happens):  # noqa: F811
    """Docker looks the name up during the start. By then it can belong to a container that nobody checked, and the bot
    would trade there until it is stopped again. ``happens`` runs right after Docker answered for the VPN container."""
    monkeypatch.setenv("DOCKER_BOT_NETWORK_MODE", f"container:{named_by}")
    (bots / "instances" / NAME).mkdir()
    bot = daemon.add(NAME, f"container:{VPN_NAME}")
    get = daemon.containers.get

    def get_and_go_on(name):
        container = get(name)
        if container is not daemon.vpn:
            return container
        answer = copy.copy(container)  # what docker-py read keeps the name of that moment
        happens(daemon)
        return answer

    daemon.containers.get = get_and_go_on

    with pytest.raises(HTTPException) as refused:
        await start_container(NAME, make_service(daemon))

    assert refused.value.status_code == 409
    assert "was not started. Deploy it again" in refused.value.detail
    assert daemon.changes == []
    assert daemon.by_name[NAME] is bot and bot.status == "exited"  # it keeps its container and the log in it


@pytest.mark.parametrize("network, changes", [(f"container:{VPN_NAME}", []), (IN_THE_VPN, [("start", NAME)])],
                         ids=["by_name", "by_id"])
async def test_a_bot_that_runs_already_is_not_stopped_by_another_start(bots, daemon, network, changes):  # noqa: F811
    """It trades and can have orders, so it is neither stopped nor reported as one to deploy again. Docker does nothing with
    the start of a bot that runs; one that is bound to a name is not even handed to it, because it can have stopped since."""
    (bots / "instances" / NAME).mkdir()
    daemon.add(NAME, network, status="running")

    assert (await start_container(NAME, make_service(daemon)))["success"] is True
    assert daemon.changes == changes


def stand_in_archiver():
    """Its archive is always complete. As the real one, it then lets its caller remove the container."""
    archiver = MagicMock()
    archiver.archive_locally.side_effect = lambda name, instance_dir, before_delete: before_delete()
    return archiver


@pytest.mark.parametrize("stranger", ["gateway", VPN_NAME])
@pytest.mark.parametrize("length", [4, 64], ids=["beginning_of_the_id", "whole_id"])
async def test_the_id_of_another_container_is_not_the_name_of_a_bot(bots, daemon, stranger, length):  # noqa: F811
    """Docker answers to it all the same, and an old folder can have such a name."""
    daemon.add("gateway", "bridge", "9a" * 32, "running")
    name = daemon.by_name[stranger].id[:length]
    (bots / "instances" / name).mkdir()
    archiver = stand_in_archiver()

    with pytest.raises(HTTPException) as refused:
        await start_container(name, make_service(daemon))
    answer = await remove_container(name, docker_service=make_service(daemon), bot_archiver=archiver)

    assert refused.value.status_code == 404
    assert answer["success"] is False and answer["error"] == "not_found"
    assert daemon.changes == []
    archiver.archive_locally.assert_called_once()  # the folder is that of a bot whose container is gone, as before


# ---------------------------------------------------------------------------
# Switched off on the NAS
# ---------------------------------------------------------------------------

@pytest.fixture
def api(monkeypatch, tmp_path, own_login):
    """The real application with its login, its Gateway service, its self-upgrade and its service for bots. Their Docker
    client writes down every call, and it has a Gateway that runs."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(main.app, "dependency_overrides", {})
    main._rate_limiter._requests.clear()
    client = MagicMock()
    client.containers.get.return_value = MagicMock(id="gateway-1", status="running", labels={}, attrs={})
    client.containers.get.return_value.name = "gateway"
    client.containers.get.return_value.image.tags = ["hummingbot/gateway:development"]
    gateway = GatewayService.__new__(GatewayService)
    gateway.SOURCE_PATH = gateway.BOTS_PATH = str(tmp_path)
    gateway.client = client
    upgrade = SelfUpgradeService(SimpleNamespace(client=client))
    monkeypatch.setattr(main.app.state, "gateway_service", gateway, raising=False)
    monkeypatch.setattr(main.app.state, "self_upgrade_service", upgrade, raising=False)
    monkeypatch.setattr(main.app.state, "docker_service", make_service(client), raising=False)
    monkeypatch.setattr(main.app.state, "bots_orchestrator", MagicMock(
        stopping_bots=set(), is_bot_stopping=MagicMock(return_value=False)), raising=False)
    monkeypatch.setattr(main.app.state, "bot_archiver", stand_in_archiver(), raising=False)
    monkeypatch.setattr(gateway_service, "ensure_gateway_certs", MagicMock())
    http = TestClient(main.app)
    http.auth = own_login
    yield SimpleNamespace(http=http, docker=client)
    main._rate_limiter._requests.clear()


BLOCKED = [
    ("/gateway/start", {}, 400),  # it runs already
    ("/gateway/restart", None, 200),
    ("/system/upgrade", None, 409),  # not started by Docker Compose
]


@pytest.mark.parametrize("path, body", [(path, body) for path, body, _ in BLOCKED] + [
    ("/gateway/restart", {}), ("/system/upgrade", {"acknowledge_executor_loss": True})])
@pytest.mark.parametrize("set_by", ["settings", "environment"])
def test_on_the_nas_a_route_refuses_before_any_docker_call(api, tmp_path, monkeypatch, path, body, set_by):
    if set_by == "settings":
        monkeypatch.setattr(settings.security, "deployment", "nas")
    else:
        monkeypatch.setenv("HBOT_API_DEPLOYMENT", " NAS ")

    response = api.http.post(path, json=body)

    assert response.status_code == 403
    assert "HBOT_API_DEPLOYMENT=nas" in response.json()["detail"] and "VPN" in response.json()["detail"]
    assert api.docker.mock_calls == []
    gateway_service.ensure_gateway_certs.assert_not_called()
    assert os.listdir(tmp_path) == []


@pytest.mark.parametrize("path, body, status", BLOCKED)
def test_elsewhere_the_same_route_goes_on(api, path, body, status):
    assert api.http.post(path, json=body).status_code == status
    assert api.docker.mock_calls != []


@pytest.mark.parametrize("path, status_elsewhere", [("start-container", 409), ("remove-container", 200)])
def test_on_the_nas_a_folder_does_not_make_gateway_a_bot(api, tmp_path, monkeypatch, path, status_elsewhere):
    """An old bot can have left a folder of that name, and by such a folder these two routes know a bot."""
    (tmp_path / "bots/instances/gateway").mkdir(parents=True)
    container = api.docker.containers.get.return_value
    container.stop.side_effect = lambda timeout: setattr(container, "status", "exited")  # a removal stops it first
    assert api.http.post(f"/docker/{path}/gateway").status_code == status_elsewhere
    assert api.docker.mock_calls != []
    api.docker.reset_mock()
    main.app.state.bot_archiver.reset_mock()

    monkeypatch.setattr(settings.security, "deployment", "nas")
    response = api.http.post(f"/docker/{path}/gateway")

    assert response.status_code == 403
    assert "HBOT_API_DEPLOYMENT=nas" in response.json()["detail"]
    assert api.docker.mock_calls == []
    assert main.app.state.bot_archiver.mock_calls == []


def test_on_the_nas_a_bot_can_still_be_removed(api, tmp_path, monkeypatch):
    (tmp_path / "bots/instances" / NAME).mkdir(parents=True)
    container = api.docker.containers.get.return_value
    container.name, container.status = NAME, "exited"
    monkeypatch.setattr(settings.security, "deployment", "nas")

    assert api.http.post(f"/docker/remove-container/{NAME}").json()["success"] is True
    # Nothing but this bot is looked up: first to see that it is stopped, then to remove it.
    assert api.docker.containers.get.call_args_list == [call(NAME)] * 2
    container.remove.assert_called_once()


@pytest.mark.parametrize("deployed_on, gateway_goes", [("nas", False), ("", True)], ids=["nas", "elsewhere"])
def test_the_cleanup_leaves_gateway_alone_on_the_nas(api, tmp_path, monkeypatch, deployed_on, gateway_goes):
    exited = {}
    for name in ("gateway", NAME):
        (tmp_path / "bots/instances" / name).mkdir(parents=True)
        exited[name] = MagicMock()
        exited[name].name = name
    api.docker.containers.list.return_value = list(exited.values())
    monkeypatch.setattr(settings.security, "deployment", deployed_on)

    assert api.http.post("/docker/clean-exited-containers").status_code == 200

    assert exited[NAME].remove.called is True
    assert exited["gateway"].remove.called is gateway_goes


def test_on_the_nas_the_login_comes_first(api, monkeypatch):
    monkeypatch.setattr(settings.security, "deployment", "nas")
    api.http.auth = None
    assert [api.http.post(path, json=body).status_code for path, body, _ in BLOCKED] == [401] * 3


def test_on_the_nas_the_status_can_still_be_read(api, monkeypatch):
    monkeypatch.setattr(settings.security, "deployment", "nas")

    assert api.http.get("/gateway/status").json()["running"] is True
    assert api.http.get("/system/upgrade/status").status_code == 200
    preflight = api.http.get("/system/upgrade/preflight")
    assert preflight.status_code == 200
    assert preflight.json()["can_upgrade"] is False
    assert "HBOT_API_DEPLOYMENT=nas" in preflight.json()["blocked_reason"]


@pytest.mark.parametrize("deployed_on, certificates", [("nas", False), ("", True)], ids=["nas", "elsewhere"])
async def test_a_bot_gets_gateway_certificates_except_on_the_nas(
        bots, daemon, monkeypatch, deployed_on, certificates):  # noqa: F811
    monkeypatch.setattr(settings.security, "deployment", deployed_on)

    assert (await deploy("service", daemon))["success"] is True

    assert docker_service.ensure_gateway_certs.called is certificates
    mounted = {volume["bind"] for volume in daemon.created_with["volumes"].values()}
    assert ("/home/hummingbot/certs" in mounted) is certificates
    assert ("gateway" in client_config(bots)) is certificates


@pytest.mark.parametrize("deployed_on, manages_gateway", [("nas", False), ("", True)], ids=["nas", "elsewhere"])
async def test_the_start_of_the_api_manages_no_gateway_on_the_nas(monkeypatch, deployed_on, manages_gateway):
    """It created the certificates at every start, and restarted a Gateway that had others."""
    services = {}
    for name in ("AsyncDatabaseManager", "UnifiedConnectorService", "MarketDataService", "TradingService", "AccountsService",
                 "TradingHistoryService", "GatewayAMMService", "GatewayCLMMService", "GatewaySwapService", "ExecutorService",
                 "BotsOrchestrator", "BacktestingService", "DockerService", "GatewayService", "SelfUpgradeService",
                 "BotArchiver", "WebSocketManager", "ExecutorWebSocketManager"):
        services[name] = MagicMock(spec=getattr(main, name))
        monkeypatch.setattr(main, name, MagicMock(return_value=services[name]))
    for name in ("ETHKeyFileSecretManger", "GatewayConfigMap", "GatewayHttpClient"):
        monkeypatch.setattr(main, name, MagicMock())
    monkeypatch.setattr(main.BackendAPISecurity, "new_password_required", staticmethod(lambda: False))
    monkeypatch.setattr(main.BackendAPISecurity, "login_account", staticmethod(lambda **kwargs: True))
    certificates = MagicMock()
    monkeypatch.setattr("utils.gateway_certs.ensure_gateway_certs", certificates)
    monkeypatch.setattr(settings.gateway, "url", "https://localhost:15888")
    monkeypatch.setattr(settings.security, "deployment", deployed_on)

    async with main.lifespan(SimpleNamespace(state=SimpleNamespace())):
        pass

    assert certificates.called is manages_gateway
    assert services["GatewayService"].reconcile_certs.called is manages_gateway
