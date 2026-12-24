"""
Tests for the stop-and-archive bot-name plumbing.

``POST /stop-and-archive-bot/{bot_name}`` used to thread three aliases of the
same string (``actual_bot_name`` / ``container_name`` /
``bot_name_for_orchestrator``) into the background task. They are now a single
``bot_name``; these tests pin that the name actually used for every
destructive step (stop container, archive directory, remove container) is the
path parameter, unmodified.

The steps are those of the fork's retirement, so the stand-ins answer its MQTT
commands, its order check and its evidence writes. The one exception to "unmodified"
is the older ``hummingbot-`` prefix: when no container has the given name, the
endpoint accepts the only one that differs by it, and refuses everything else.

Run with: pytest test/test_stop_and_archive_bot_name.py -v
"""
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from docker.errors import NotFound
from fastapi import BackgroundTasks

import services.bots_orchestrator as orchestrator_module
from routers.bot_orchestration import stop_and_archive_bot as stop_and_archive_endpoint
from services.bots_orchestrator import BotsOrchestrator

BOT_NAME = "hummingbot-pmm-1"


class _StubMQTT:
    """A bot that accepts the stop and then reports that no strategy is running."""

    def __init__(self):
        self.commands = []
        self.cleared = []

    async def publish_command_with_ack(self, bot_id, command, data, timeout=30.0, qos=1, on_published=None):
        self.commands.append((bot_id, command))
        if on_published is not None:
            await on_published()
        reply = {"status": 200, "msg": ""}
        if command == "status":
            reply = {"status": 400, "msg": "No strategy is currently running!"}
        return {"published": True, "response": {"data": reply}}

    def clear_bot_controller_reports(self, bot_id):
        self.cleared.append(("reports", bot_id))

    def clear_bot_data(self, bot_id):
        self.cleared.append(("all", bot_id))


class _StubOrchestrator(BotsOrchestrator):
    """Real stop_and_archive_bot and real name resolution, but no Docker/MQTT/database side effects."""

    def __init__(self, containers=(BOT_NAME,)):  # noqa: D107 - deliberately skips BotsOrchestrator.__init__
        for name in containers:  # what a container of this API runs on
            os.makedirs(os.path.join("bots", "instances", name))
        self.active_bots = {name: {"status": "running"} for name in containers}
        self.stopping_bots = set()
        self.mqtt_manager = _StubMQTT()
        self.db_manager = SimpleNamespace(get_session_context=self._session)
        self.docker_client = SimpleNamespace(containers=SimpleNamespace(get=self._get_container))
        self._compose_project = ""
        self._containers = containers
        self.calls = {
            "get_bot_status": [],
            "harvest_purses": [],
        }

    @asynccontextmanager
    async def _session(self):
        yield None

    def _get_container(self, name):
        if name not in self._containers:
            raise NotFound(f"No such container: {name}")
        conf = {"Source": os.path.abspath(os.path.join("bots", "instances", name, "conf")),
                "Destination": "/home/hummingbot/conf"}
        return SimpleNamespace(name=name, labels={}, attrs={"Mounts": [conf]})

    def get_bot_status(self, bot_name):
        self.calls["get_bot_status"].append(bot_name)
        return {"performance": {}}

    async def _harvest_purses(self, instance_dir, source_instance_name, bot_name, final_status=None):
        self.calls["harvest_purses"].append((instance_dir, source_instance_name, bot_name))
        return []


class _StubDocker:
    def __init__(self):
        self.stopped = []
        self.status_checked = []
        self.removed = []

    def stop_container(self, container_name):
        self.stopped.append(container_name)

    def get_container_status(self, container_name):
        self.status_checked.append(container_name)
        return {"success": True, "state": {"status": "exited", "exit_code": 0}}

    def remove_container(self, container_name, force=True):
        self.removed.append((container_name, force))
        return {"success": True}


class _StubArchiver:
    def __init__(self):
        self.archived = []

    def archive_locally(self, bot_name, instance_dir):
        self.archived.append((bot_name, instance_dir))

    def archive_and_upload(self, bot_name, instance_dir, bucket_name=None):
        self.archived.append((bot_name, instance_dir, bucket_name))


@pytest.fixture(autouse=True)
def own_working_directory(tmp_path, monkeypatch):
    """The API finds bots/instances in its working directory, and here so does Docker."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("BOTS_PATH", raising=False)


@pytest.fixture
def no_sleep(monkeypatch):
    """The workflow waits for late fills; skip the wall-clock wait."""
    async def _instant(_seconds):
        return None

    monkeypatch.setattr(orchestrator_module.asyncio, "sleep", _instant)


@pytest.fixture
def run_writes(monkeypatch):
    """Capture the name of every read and write of the bot run, in order."""
    seen = []

    class _StubRunRepo:
        def __init__(self, session):
            pass

        async def get_latest_bot_run(self, bot_name):
            seen.append(("account", bot_name))
            return SimpleNamespace(account_name="acct")

        async def update_bot_run_retirement_evidence(self, bot_name, evidence):
            seen.append(("evidence", bot_name))

        async def finalize_bot_run_retirement(self, bot_name, evidence, final_status=None, error_message=None,
                                              archived=False, run_id=None):
            seen.append(("finalized" if error_message is None else "finalized as an error", bot_name))
            if archived:
                seen.append(("archived", bot_name))
            return SimpleNamespace(id=1, run_status="STOPPED", retirement_status="VERIFIED")

    class _StubOrderRepo:
        def __init__(self, session):
            pass

        async def get_orders_summary(self, account_name):
            return {"total_orders": 1, "active_orders": 0}

    monkeypatch.setattr(orchestrator_module, "BotRunRepository", _StubRunRepo)
    monkeypatch.setattr(orchestrator_module, "OrderRepository", _StubOrderRepo)
    return seen


async def test_every_step_uses_the_bot_name_verbatim(no_sleep, run_writes):
    """All 8 steps address the bot by the exact name they were given."""
    orch = _StubOrchestrator()
    docker_manager = _StubDocker()
    bot_archiver = _StubArchiver()

    await orch.stop_and_archive_bot(
        bot_name=BOT_NAME,
        skip_order_cancellation=True,
        archive_locally=True,
        s3_bucket=None,
        docker_manager=docker_manager,
        bot_archiver=bot_archiver,
    )

    instance_dir = os.path.join("bots", "instances", BOT_NAME)
    # Steps 1-3: MQTT-side identity
    assert orch.calls["get_bot_status"] == [BOT_NAME]
    assert orch.mqtt_manager.commands == [(BOT_NAME, "stop"), (BOT_NAME, "status")]
    # Steps 5 and 7: container identity
    assert docker_manager.stopped == [BOT_NAME]
    assert docker_manager.status_checked == [BOT_NAME, BOT_NAME]  # it exited, and it is still stopped at the archive
    assert docker_manager.removed == [(BOT_NAME, False)]
    # Step 5.5: the purse journal is read from the instance directory, before the archive
    assert orch.calls["harvest_purses"] == [(instance_dir, BOT_NAME, BOT_NAME)]
    # Step 6: archive identity and instance directory
    assert bot_archiver.archived == [(BOT_NAME, instance_dir)]
    # Every read and write of the run, and step 8 at its end: finalized and marked archived
    assert {name for _, name in run_writes} == {BOT_NAME}
    assert [step for step, _ in run_writes][-2:] == ["finalized", "archived"]
    # Cleanup: stopping flag cleared and bot dropped from active_bots
    assert orch.stopping_bots == set()
    assert orch.mqtt_manager.cleared == [("reports", BOT_NAME), ("all", BOT_NAME)]
    assert BOT_NAME not in orch.active_bots


async def test_s3_archive_uses_the_bot_name_verbatim(no_sleep, run_writes):
    """The S3 branch archives under the same unmodified name."""
    orch = _StubOrchestrator()
    bot_archiver = _StubArchiver()

    await orch.stop_and_archive_bot(
        bot_name=BOT_NAME,
        skip_order_cancellation=True,
        archive_locally=False,
        s3_bucket="my-bucket",
        docker_manager=_StubDocker(),
        bot_archiver=bot_archiver,
    )

    assert bot_archiver.archived == [
        (BOT_NAME, os.path.join("bots", "instances", BOT_NAME), "my-bucket")
    ]


async def _request(bot_name, bots_manager, **kwargs):
    """Call the endpoint. Returns its answer and the background tasks it scheduled."""
    background_tasks = BackgroundTasks()
    bots_manager.stop_and_archive_bot = "sentinel"
    response = await stop_and_archive_endpoint(
        bot_name=bot_name,
        background_tasks=background_tasks,
        bots_manager=bots_manager,
        docker_manager=kwargs.get("docker_manager"),
        bot_archiver=kwargs.get("bot_archiver"),
    )
    return response, background_tasks.tasks


async def test_endpoint_schedules_the_background_task_with_the_path_name():
    """The endpoint hands the background task the path parameter, unmodified."""
    docker_manager = object()
    bot_archiver = object()

    response, tasks = await _request(
        BOT_NAME, _StubOrchestrator(), docker_manager=docker_manager, bot_archiver=bot_archiver)

    assert response["status"] == "success"
    assert response["details"]["bot_name"] == BOT_NAME
    assert len(tasks) == 1
    task = tasks[0]
    assert task.func == "sentinel"
    assert task.kwargs["bot_name"] == BOT_NAME
    assert task.kwargs["docker_manager"] is docker_manager
    assert task.kwargs["bot_archiver"] is bot_archiver
    # The three aliases are gone: the name is passed exactly once.
    assert [k for k in task.kwargs if "name" in k] == ["bot_name"]


async def test_endpoint_accepts_the_name_without_the_older_prefix():
    """The task gets the container that the answer names, and the given name for the evidence."""
    response, tasks = await _request("pmm-1", _StubOrchestrator())

    assert response["status"] == "success"
    assert (response["details"]["bot_name"], response["details"]["container_name"]) == ("pmm-1", BOT_NAME)
    assert BOT_NAME in response["message"]
    assert [(task.kwargs["bot_name"], task.kwargs["requested_as"]) for task in tasks] == [(BOT_NAME, "pmm-1")]


async def test_endpoint_reports_not_found_for_an_inactive_bot():
    """An unknown bot is refused before anything destructive is scheduled."""
    response, tasks = await _request(BOT_NAME, _StubOrchestrator(containers=("other-bot",)))

    assert response["status"] == "error"
    assert response["details"]["bot_name"] == BOT_NAME
    assert response["details"]["active_bots"] == ["other-bot"]
    assert "manages no container" in response["message"]
    assert tasks == []


async def test_endpoint_refuses_a_container_whose_bot_is_not_active():
    bots_manager = _StubOrchestrator()
    bots_manager.active_bots = {"other-bot": {}}

    response, tasks = await _request(BOT_NAME, bots_manager)

    assert response["status"] == "error"
    assert "not found in active bots" in response["message"]
    assert tasks == []


async def test_endpoint_refuses_a_name_that_matches_several_containers():
    containers = ("pmm-1", "hummingbot-hummingbot-pmm-1")

    response, tasks = await _request(BOT_NAME, _StubOrchestrator(containers=containers))

    assert response["status"] == "error"
    for name in containers:
        assert name in response["details"]["reason"]
    assert tasks == []


async def test_endpoint_refuses_a_bot_that_is_already_being_retired():
    bots_manager = _StubOrchestrator()
    bots_manager.set_bot_stopping(BOT_NAME)

    response, tasks = await _request("pmm-1", bots_manager)

    assert response["status"] == "error"
    assert "already being stopped" in response["message"]
    assert tasks == []
