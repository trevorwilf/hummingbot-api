"""API-3.1: a bot starts only behind the VPN, and only from its own image.

The real deployment, the real routes and the real application run here. Only the Docker daemon is a stand-in: ``FakeDocker``
keeps containers and images, and it writes down every call that changes something. So ``daemon.changes == []`` means that
nothing was created, started, stopped, removed or pulled.
"""
import logging
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from docker.errors import DockerException, ImageNotFound, NotFound
from fastapi import HTTPException
from fastapi.testclient import TestClient
from requests.exceptions import ReadTimeout

import main
from config import settings
from docker_stand_in import VPN_ID, VPN_NAME
from models import V2ScriptDeployment
from routers.bot_orchestration import deploy_v2_controllers, deploy_v2_script, fs_util
from routers.docker import start_container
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
    def __init__(self, daemon, name, container_id, network_mode, status):
        self.daemon, self.name, self.id = daemon, name, container_id
        self.attrs = {"Id": container_id, "State": {"Status": status}, "HostConfig": {"NetworkMode": network_mode}}

    def start(self):
        self.daemon.change("start", self.name)

    def reload(self):
        """Only this shows how the container really came up."""
        self.daemon.fail("reload")
        if self.daemon.comes_up_in is not AS_ASKED:
            self.attrs["HostConfig"]["NetworkMode"] = self.daemon.comes_up_in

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
        if name in (VPN_NAME, VPN_ID):
            self.fail("get_the_vpn")
        for container in self.by_name.values():
            if name in (container.name, container.id):
                return container
        raise NotFound(f"no such container: {name}")

    def _create(self, **kwargs):
        self.change("create", kwargs["name"])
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
    ({}, "could not be checked"),
], ids=["gone", "exited", "created", "paused", "restarting", "exited_healthy", "starting", "unhealthy", "empty_health",
        "unreadable_health", "unreadable"])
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
    assert any(record.levelno == logging.CRITICAL for record in caplog.records) is stays


async def test_a_start_that_fails_leaves_no_container(bots, daemon):  # noqa: F811
    daemon.errors["start"] = DAEMON_ERROR

    response = await deploy("service", daemon)

    assert response["success"] is False
    assert "stopped and removed" in response["message"]
    assert daemon.changes == [("create", NAME), ("start", NAME), ("stop", NAME, 0), ("remove", NAME, True)]


async def test_a_start_without_an_answer_leaves_no_container(bots, daemon):  # noqa: F811
    """The bot may run by then, and nobody has seen in which network."""
    daemon.errors["start"] = ReadTimeout("no answer")

    with pytest.raises(ReadTimeout):
        await deploy("service", daemon)

    assert daemon.changes[2:] == [("stop", NAME, 0), ("remove", NAME, True)]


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
    f"evil/hummingbot-nonkyc:{COMMIT}", f"registry.example:5000/hummingbot-nonkyc:{COMMIT}", "hummingbot", "sha256:1"])
async def test_an_image_of_another_repository_is_refused(bots, daemon, written, way, requested):  # noqa: F811
    daemon.images_here.add(requested)  # it is there, so only its name can refuse it

    reason, message = await refusal_of(way, daemon, image=requested)

    assert reason == "BOT_IMAGE_REFUSED"
    assert f"'{requested}'" in message and "DOCKER_BOT_IMAGE" in message
    assert_nothing_happened(bots, daemon, written)


@pytest.mark.parametrize("requested", ["hummingbot-nonkyc:another-commit", f"hummingbot-nonkyc@sha256:{'cd' * 32}"])
async def test_another_image_of_the_same_repository_is_used_and_recorded(bots, daemon, requested):  # noqa: F811
    daemon.images_here.add(requested)
    bots_manager = MagicMock(create_bot_run=AsyncMock())

    assert (await deploy("script_route", daemon, bots_manager, image=requested))["success"] is True

    assert daemon.created_with["image"] == requested
    assert bots_manager.create_bot_run.await_args.kwargs["image_version"] == requested


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("requested", [None, "hummingbot-nonkyc:another-commit"], ids=["of_the_setting", "requested"])
async def test_an_image_that_is_not_there_is_refused_and_never_pulled(bots, daemon, written, way, requested):  # noqa: F811
    daemon.images_here.clear()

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


# ---------------------------------------------------------------------------
# A stopped bot is started again
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("network, starts", [
    (IN_THE_VPN, True), (f"container:{VPN_NAME}", True),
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


# ---------------------------------------------------------------------------
# Switched off on the NAS
# ---------------------------------------------------------------------------

@pytest.fixture
def api(monkeypatch, tmp_path, own_login):
    """The real application with its login, its Gateway service and its self-upgrade. Their Docker client writes down every
    call, and it has a Gateway that runs."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(main.app, "dependency_overrides", {})
    main._rate_limiter._requests.clear()
    client = MagicMock()
    client.containers.get.return_value = MagicMock(id="gateway-1", status="running", labels={}, attrs={})
    client.containers.get.return_value.image.tags = ["hummingbot/gateway:development"]
    gateway = GatewayService.__new__(GatewayService)
    gateway.SOURCE_PATH = gateway.BOTS_PATH = str(tmp_path)
    gateway.client = client
    upgrade = SelfUpgradeService(SimpleNamespace(client=client))
    monkeypatch.setattr(main.app.state, "gateway_service", gateway, raising=False)
    monkeypatch.setattr(main.app.state, "self_upgrade_service", upgrade, raising=False)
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
