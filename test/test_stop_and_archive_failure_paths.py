"""
Tests for the stop-and-archive failure paths.

``BotsOrchestrator.stop_and_archive_bot`` used to ``return`` silently when the
bot process failed to stop, or when the container was still alive after every
retry. The run row was left without a word about it, and the caller had already
been told the background task started fine.

Upstream closed such a run with the status ERROR. In this fork a run says STOPPED
or ERROR only when it is known that the bot stopped, and on these paths it may
still trade. So the row must show what happened without claiming a stop: the run
status stays, the failure is stored in the retirement evidence, and the bot stays
in the active list. The tests keep upstream's names, although no run is marked as
an error any more. They read the row from a real database.

Run with: pytest test/test_stop_and_archive_failure_paths.py -v
"""
import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from docker.errors import NotFound
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import services.bots_orchestrator as orchestrator_module
from database import BotRunRepository
from database.models import Base, BotRun
from services.bots_orchestrator import BotsOrchestrator, RetirementTimeouts

BOT_NAME = "hummingbot-pmm-1"

ACCEPTED = {"data": {"status": 200, "msg": ""}}


class _SyncSession:
    """The awaitable calls of the repositories on a synchronous session."""

    def __init__(self, session):
        self._session = session

    async def execute(self, *args, **kwargs):
        return self._session.execute(*args, **kwargs)

    async def flush(self):
        self._session.flush()

    async def refresh(self, obj):
        self._session.refresh(obj)


class _Database:
    """A real SQLite database with one run of the bot, which is RUNNING."""

    def __init__(self):
        engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
        Base.metadata.create_all(engine)
        self._sessionmaker = sessionmaker(engine, expire_on_commit=False)
        with self._sessionmaker.begin() as session:
            session.add(BotRun(
                bot_name=BOT_NAME, instance_name=BOT_NAME, strategy_type="script", strategy_name="s",
                account_name="acct", deployment_status="DEPLOYED", run_status="RUNNING"))

    @asynccontextmanager
    async def get_session_context(self):
        with self._sessionmaker.begin() as session:
            yield _SyncSession(session)

    def run(self):
        with self._sessionmaker() as session:
            return session.execute(select(BotRun)).scalar_one()


class _StubMQTT:
    """``stop_result`` is what MQTTManager.publish_command_with_ack reports for the stop."""

    def __init__(self, stop_result):
        self._stop_result = stop_result
        self.cleared = []

    async def publish_command_with_ack(self, bot_id, command, data, timeout=30.0, qos=1, on_published=None):
        result = self._stop_result if command == "stop" else {"published": True, "response": None}
        if result["published"] and on_published is not None:
            await on_published()
        return result

    def clear_bot_controller_reports(self, bot_id):
        pass

    def clear_bot_data(self, bot_id):
        self.cleared.append(bot_id)


class _StubOrchestrator(BotsOrchestrator):
    """Real stop_and_archive_bot, but no Docker/MQTT side effects."""

    def __init__(self, stop_result, db_manager):  # noqa: D107 - deliberately skips BotsOrchestrator.__init__
        self.active_bots = {BOT_NAME: {"status": "running"}}
        self.stopping_bots = set()
        self.mqtt_manager = _StubMQTT(stop_result)
        self.db_manager = db_manager
        self.docker_client = SimpleNamespace(containers=SimpleNamespace(get=self._get_container))
        self._compose_project = ""

    @staticmethod
    def _get_container(name):
        if name != BOT_NAME:
            raise NotFound(f"No such container: {name}")
        conf = {"Source": os.path.abspath(os.path.join("bots", "instances", name, "conf")),
                "Destination": "/home/hummingbot/conf"}
        return SimpleNamespace(name=name, labels={}, attrs={"Mounts": [conf]})

    def get_bot_status(self, bot_name):
        return {"performance": {}}


class _StubDocker:
    """Container that never reaches the ``exited`` state."""

    def __init__(self):
        self.stop_attempts = 0
        self.removed = []

    def stop_container(self, container_name):
        self.stop_attempts += 1

    def get_container_status(self, container_name):
        return {"success": True, "state": {"status": "running"}}

    def remove_container(self, container_name, force=True):
        self.removed.append((container_name, force))
        return {"success": True}


class _StubArchiver:
    def __init__(self):
        self.archived = []

    def archive_locally(self, bot_name, instance_dir, before_delete=None):
        self.archived.append((bot_name, instance_dir))

    def archive_and_upload(self, bot_name, instance_dir, bucket_name=None, before_delete=None):
        self.archived.append((bot_name, instance_dir, bucket_name))


@pytest.fixture
def no_sleep(monkeypatch):
    """The workflow sleeps between steps; skip the wall-clock waits."""
    async def _instant(_seconds):
        return None

    monkeypatch.setattr(orchestrator_module.asyncio, "sleep", _instant)


@pytest.fixture(autouse=True)
def instance_folder(tmp_path, monkeypatch):
    """What the container runs on, in the working directory."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("BOTS_PATH", raising=False)
    (tmp_path / "bots" / "instances" / BOT_NAME).mkdir(parents=True)


@pytest.fixture
def database():
    return _Database()


async def _run(orch, docker_manager):
    bot_archiver = _StubArchiver()
    await orch.stop_and_archive_bot(
        bot_name=BOT_NAME,
        skip_order_cancellation=True,
        archive_locally=True,
        s3_bucket=None,
        docker_manager=docker_manager,
        bot_archiver=bot_archiver,
        retirement_timeouts=RetirementTimeouts(quiescence_timeout=0, zero_open_orders_timeout=0),
    )
    # None of these paths may archive or remove anything.
    assert bot_archiver.archived == []
    assert docker_manager.removed == []


def _evidence_of_a_run_that_is_not_closed(database):
    """The row claims no stop. Returns the evidence it holds."""
    run = database.run()
    assert (run.run_status, run.stopped_at, run.error_message) == ("RUNNING", None, None)
    assert (run.deployment_status, run.retirement_status) == ("DEPLOYED", "UNVERIFIED")
    return json.loads(run.retirement_evidence)


def _assert_the_bot_stays_visible(orch):
    assert orch.stopping_bots == set()
    assert BOT_NAME in orch.active_bots
    assert orch.mqtt_manager.cleared == []


async def test_failed_bot_stop_marks_the_run_errored(no_sleep, database):
    """A stop that was not sent is stored in the evidence, and the run is not closed."""
    orch = _StubOrchestrator({"published": False, "response": None}, database)
    docker_manager = _StubDocker()

    await _run(orch, docker_manager)

    evidence = _evidence_of_a_run_that_is_not_closed(database)
    assert "stop command could not be published" in evidence["failure"]
    assert "stop_requested_at" not in evidence
    # It really did bail out before touching the container.
    assert docker_manager.stop_attempts == 0
    _assert_the_bot_stays_visible(orch)


async def test_no_stop_response_marks_the_run_errored(no_sleep, database):
    """A missing stop response is recorded too, not swallowed: the stop counts as requested and
    never as acknowledged, and the evidence says how the retirement ended."""
    orch = _StubOrchestrator({"published": True, "response": None}, database)
    docker_manager = _StubDocker()

    await _run(orch, docker_manager)

    evidence = _evidence_of_a_run_that_is_not_closed(database)
    assert evidence["stop_requested_at"] is not None
    assert "stop_ack_at" not in evidence
    assert evidence["quiescence_basis"] == "timeout"
    assert docker_manager.stop_attempts == 10
    assert evidence["failure"] == "container did not exit after 10 stop attempts"
    _assert_the_bot_stays_visible(orch)


async def test_container_stop_retry_exhaustion_marks_the_run_errored(no_sleep, database):
    """A container that never exits leaves a failure naming the retry count."""
    orch = _StubOrchestrator({"published": True, "response": ACCEPTED}, database)
    docker_manager = _StubDocker()

    await _run(orch, docker_manager)

    assert docker_manager.stop_attempts == 10
    evidence = _evidence_of_a_run_that_is_not_closed(database)
    assert evidence["stop_ack_at"] is not None
    assert evidence["failure"] == "container did not exit after 10 stop attempts"
    assert "process_exited_at" not in evidence
    _assert_the_bot_stays_visible(orch)


async def test_database_failure_while_recording_the_error_is_swallowed(no_sleep, monkeypatch, database):
    """Recording the error must never raise out of the background task. Only that write fails."""
    refused = []

    class _RefusesTheFailure(BotRunRepository):
        async def update_bot_run_retirement_evidence(self, bot_name, evidence):
            if "failure" in evidence:
                refused.append((bot_name, evidence["failure"]))
                raise RuntimeError("database is down")
            return await super().update_bot_run_retirement_evidence(bot_name, evidence)

    monkeypatch.setattr(orchestrator_module, "BotRunRepository", _RefusesTheFailure)
    orch = _StubOrchestrator({"published": False, "response": None}, database)

    await _run(orch, _StubDocker())

    assert refused == [(BOT_NAME, "stop command could not be published to the broker")]
    evidence = _evidence_of_a_run_that_is_not_closed(database)
    assert evidence["initiated_at"] is not None  # the evidence so far
    assert "failure" not in evidence
    _assert_the_bot_stays_visible(orch)


async def test_database_that_is_down_all_the_time_is_swallowed(no_sleep, monkeypatch, database):
    class _ExplodingRepo:
        def __init__(self, session):
            raise RuntimeError("database is down")

    monkeypatch.setattr(orchestrator_module, "BotRunRepository", _ExplodingRepo)
    orch = _StubOrchestrator({"published": False, "response": None}, database)

    await _run(orch, _StubDocker())

    _assert_the_bot_stays_visible(orch)
