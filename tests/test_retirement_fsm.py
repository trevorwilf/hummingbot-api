"""Phase 7 (CDX-005 / CDX-M03): acknowledged-retirement state machine.

Covers:
  * BotRunRepository.finalize_bot_run_retirement — VERIFIED is computable ONLY
    from complete evidence; every postcondition gate is exercised (missing key
    K → UNVERIFIED with K recorded), including the ordering claim that a
    verified-STOPPED row cannot be persisted without the exchange-confirmed
    zero-open-orders evidence. The required-evidence set is pinned to a
    LITERAL spec tuple (SPEC_REQUIRED_EVIDENCE) — never generated from the
    implementation constant (CDX-R07).
  * BotsOrchestrator.stop_and_archive_bot — the full state machine against a
    REAL in-memory sqlite DB: happy path (VERIFIED), no/error/malformed stop
    ack → UNVERIFIED, no quiescence → UNVERIFIED with zero-order confirmation
    never attempted and no state flush despite exit 0 (CDX-R01/R02/R03),
    open orders at timeout → UNVERIFIED, dirty container exit → UNVERIFIED,
    no connector to ask → fail-closed UNVERIFIED, archive failure → UNVERIFIED,
    publish failure → run row untouched, crash at a stage boundary → the
    stage's evidence already persisted (CDX-R06),
    skip_order_cancellation recorded + never VERIFIED (API-3.2; CDX-R08).
    What proves a stop, the open orders and the archive: test_proven_stop.py.
  * The schema migration (the real alembic baseline->head upgrade, which
    replaced the ad-hoc startup ALTERs in phase 9) — legacy STOPPED rows land
    UNVERIFIED (CDX-R09).
  * resume_service._guard_ungraceful_source (via run_guards) — legacy STOPPED
    rows, UNVERIFIED retirements, and VERIFIED markers with absent/malformed/
    incomplete evidence all refuse (CDX-R04); a fully-evidenced VERIFIED row
    passes; the pre-existing resume_accept_ungraceful human override still
    works, default refuse.
  * MQTTManager.publish_command_with_ack — publication and acknowledgement are
    reported separately; same-millisecond reply topics never collide
    (CDX-R05); on_published fires between publish and ack (CDX-R06).
  * DockerService.get_container_status — exit_code is actually extracted from
    container attrs (the old getattr-on-a-dict always returned None).
  * API-2.1: one name for a bot. It is resolved once, and every step uses the name
    of its container; a name without exactly one managed container touches nothing.
    A failed archive keeps the container. While the container was not seen to exit,
    the run keeps its status, the evidence says what failed, and the bot stays in
    the active list. The same holds when the container does not stay stopped. A write,
    a read or a call to Docker that failed ends the retirement unverified.

Test authenticity: persistence tests run the REAL repositories against a REAL
sqlite database. The environment has no async sqlite driver (aiosqlite), so a
thin adapter awaits the same calls against a synchronous Session — every SQL
statement, column default and constraint executes for real; only the await
plumbing is adapted. Mocked things are the unavoidable externals: the docker
daemon, the MQTT broker, the exchange, the archiver. Expected values are derived
from the phase spec and the ENGINE's wire contract (reply envelopes per
remote_iface/mqtt.py:_wrap_response, status codes per messages.py
MQTT_STATUS_CODE, the no-strategy reply per _on_cmd_status, the stop record per
test_stop_record_contract.py), never from running the implementation.
"""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import yaml
from botocore.exceptions import NoCredentialsError
from docker.errors import DockerException, NotFound
from fastapi import BackgroundTasks, FastAPI
from sqlalchemy import create_engine, inspect, select, text, update
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from database.models import Base, BotRun
from database.repositories.bot_run_repository import (
    REQUIRED_RETIREMENT_EVIDENCE,
    RETIREMENT_UNVERIFIED,
    RETIREMENT_VERIFIED,
    BotRunRepository,
    missing_retirement_evidence,
)
from deps import get_bot_archiver, get_bots_orchestrator, get_docker_service
from docker_stand_in import VPN_ID, with_vpn
from routers.bot_orchestration import get_active_bots_status
from routers.bot_orchestration import stop_and_archive_bot as stop_and_archive_endpoint
from routers.docker import router as docker_router
from services.bots_orchestrator import BotNameError, BotsOrchestrator, RetirementTimeouts
from services.docker_service import DockerService
from services.resume_service import (
    ResolvedSource,
    ResumeAbortReason,
    ResumeError,
    run_guards,
)
from utils.bot_archiver import BotArchiver
from utils.mqtt_manager import MQTTManager


# ---------------------------------------------------------------------------
# Real-DB plumbing (sync sqlite driver adapted to the async session surface)
# ---------------------------------------------------------------------------

class SyncSessionAdapter:
    """Awaitable facade over a synchronous Session — real SQL, real sqlite."""

    def __init__(self, session):
        self._session = session

    def add(self, obj):
        self._session.add(obj)

    async def execute(self, *args, **kwargs):
        return self._session.execute(*args, **kwargs)

    async def flush(self):
        self._session.flush()

    async def refresh(self, obj):
        self._session.refresh(obj)

    async def delete(self, obj):
        self._session.delete(obj)


class RealSqliteDBManager:
    """get_session_context() against one shared in-memory sqlite DB."""

    def __init__(self):
        self.engine = create_engine(
            "sqlite://",
            poolclass=StaticPool,
            connect_args={"check_same_thread": False},
        )
        Base.metadata.create_all(self.engine)
        self._sessionmaker = sessionmaker(self.engine, expire_on_commit=False)

    @asynccontextmanager
    async def get_session_context(self):
        session = self._sessionmaker()
        try:
            yield SyncSessionAdapter(session)
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()


@pytest.fixture
def db():
    return RealSqliteDBManager()


async def seed_bot_run(db, bot_name="bot1", account_name="acct", run_status=None, markets=(("nonkyc", "XMR-USDT"),)):
    """``markets`` are those of the bot's controllers when it was deployed. Without them it is a run from before the
    API kept them."""
    async with db.get_session_context() as session:
        run = await BotRunRepository(session).create_bot_run(
            bot_name=bot_name,
            instance_name=bot_name,
            strategy_type="controller",
            strategy_name="range_inventory_ladder",
            account_name=account_name,
            deployment_config={"controller_markets": [list(market) for market in markets]} if markets else {},
        )
        if run_status is not None:
            run.run_status = run_status
            await session.flush()
        return run.id


async def fetch_run(db, bot_name="bot1"):
    async with db.get_session_context() as session:
        result = await session.execute(
            select(BotRun).where(BotRun.bot_name == bot_name)
        )
        return result.scalars().first()


def evidence_of(run):
    return json.loads(run.retirement_evidence) if run.retirement_evidence else {}


# ---------------------------------------------------------------------------
# THE SPEC (independent oracles — never generated from the implementation)
# ---------------------------------------------------------------------------

TS = "2026-07-16T12:00:00+00:00"

# Phase 7 hard requirement 1: the postcondition stages that must each carry
# persisted evidence before a verified-STOPPED terminal state may exist.
# LITERAL, spec-derived, independent of REQUIRED_RETIREMENT_EVIDENCE (CDX-R07):
# if the implementation silently drops a gate, the conformance test below and
# every parametrized gate test fail instead of the test set shrinking with it.
SPEC_REQUIRED_EVIDENCE = (
    "initiated_at",                   # state machine started
    "skip_order_cancellation",        # cancellation flag recorded (spec req 3)
    "stop_requested_at",              # stop command reached the broker
    "stop_ack_at",                    # bot's validated reply: stop accepted
    "quiescence_confirmed_at",        # engine's record: the stop of this run is complete
    "zero_open_orders_confirmed_at",  # exchange-confirmed zero open orders
    "fills_drained_at",               # final-fill drain window held at zero
    "state_flushed_at",               # state flush/checkpoint confirmed
    "process_exited_at",              # process/container exit observed
    "archived_at",                    # archive completed
)


def test_required_evidence_matches_spec():
    """CDX-R07 guard: the implementation constant must equal the spec tuple."""
    assert sorted(REQUIRED_RETIREMENT_EVIDENCE) == sorted(SPEC_REQUIRED_EVIDENCE)


def full_evidence(skip_order_cancellation=False):
    ev = {k: TS for k in SPEC_REQUIRED_EVIDENCE}
    ev["skip_order_cancellation"] = skip_order_cancellation
    if not skip_order_cancellation:
        ev["cancellation_requested_at"] = TS
    return ev


def rpc_reply(status, msg=""):
    """Engine RPC reply envelope — spec: remote_iface/mqtt.py:_wrap_response
    wraps every reply as {"header": {...}, "data": response.model_dump()};
    status codes per messages.py MQTT_STATUS_CODE (SUCCESS=200, ERROR=400)."""
    return {
        "header": {
            "reply_to": "",
            "timestamp": 0,
            "content_type": "json",
            "encoding": "utf8",
            "agent": "commlib",
        },
        "data": {"status": status, "msg": msg},
    }


RPC_STOP_OK = rpc_reply(200)
RPC_STOP_ERROR = rpc_reply(400, "stop failed")
# Engine _on_cmd_status replies exactly this once trading_core.strategy is
# None. That is in the middle of the shutdown. A bot of an older build says no
# more than this, also when its shutdown is complete.
RPC_NO_STRATEGY = rpc_reply(400, "No strategy is currently running!")
RPC_STRATEGY_RUNNING = rpc_reply(200, "")


def booking(result="booked", unresolved_orders=(), **changes):
    """What the engine's stop record says of the last booking of one controller (upgrade/ENGINE_REFERENCE.md)."""
    return {"result": result, "reason": None, "unresolved_orders": list(unresolved_orders), **changes}


def with_record(reply, **changes):
    """The same status reply from the engine of today, which adds the fields of its stop record once a stop has begun."""
    record = {"stop_complete": True, "bot_run_id": "run-1", "cancel_failures": [], "in_flight_orders": [],
              "errors": [], "bookings": {"ladder": booking()}}
    return {**reply, "data": {**reply["data"], **record, **changes}}


RPC_STOP_COMPLETE = with_record(RPC_NO_STRATEGY)


# ===========================================================================
# Repository: the VERIFIED gate
# ===========================================================================

class TestFinalizeRetirementGates:
    @pytest.mark.asyncio
    async def test_full_evidence_persists_verified_stopped(self, db):
        await seed_bot_run(db)
        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement(
                "bot1", full_evidence(), final_status={"status": "stopped"}
            )
        assert row.retirement_status == RETIREMENT_VERIFIED
        assert row.run_status == "STOPPED"
        assert row.stopped_at is not None
        assert json.loads(row.final_status) == {"status": "stopped"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("missing_key", SPEC_REQUIRED_EVIDENCE)
    async def test_each_postcondition_gate(self, db, missing_key):
        """Missing evidence for ANY spec stage → the terminal state is
        UNVERIFIED, with the gap recorded for the operator."""
        await seed_bot_run(db)
        ev = full_evidence()
        ev[missing_key] = None
        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement("bot1", ev)
        assert row.retirement_status == RETIREMENT_UNVERIFIED
        assert row.run_status == "STOPPED"  # descriptive, but NOT verified
        assert missing_key in json.loads(row.retirement_evidence)["missing_evidence"]

    @pytest.mark.asyncio
    async def test_verified_cannot_precede_zero_open_orders(self, db):
        """Ordering (spec): verified-STOPPED cannot be persisted before the
        exchange-confirmed-zero-open-orders evidence exists."""
        await seed_bot_run(db)
        ev = full_evidence()
        del ev["zero_open_orders_confirmed_at"]
        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement("bot1", ev)
        assert row.retirement_status == RETIREMENT_UNVERIFIED
        assert "zero_open_orders_confirmed_at" in json.loads(row.retirement_evidence)["missing_evidence"]

    @pytest.mark.asyncio
    async def test_error_is_never_verified(self, db):
        await seed_bot_run(db)
        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement(
                "bot1", full_evidence(), error_message="container removal failed"
            )
        assert row.run_status == "ERROR"
        assert row.retirement_status == RETIREMENT_UNVERIFIED

    @pytest.mark.asyncio
    async def test_cancellation_marker_required_unless_skipped(self, db):
        """skip=False without a cancellation request marker cannot verify, and
        since API-3.2 skip=True cannot either: the terminal write is where that
        is decided. A row that an older build verified with skip=True still
        reads as complete (``missing_retirement_evidence``)."""
        await seed_bot_run(db, bot_name="bot-noskip")
        await seed_bot_run(db, bot_name="bot-skip")

        not_skipped = full_evidence(skip_order_cancellation=False)
        del not_skipped["cancellation_requested_at"]
        skipped = full_evidence(skip_order_cancellation=True)
        assert "cancellation_requested_at" not in skipped
        assert "cancellation_requested_at" in missing_retirement_evidence(not_skipped)
        assert missing_retirement_evidence(skipped) == []

        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement(
                "bot-noskip", not_skipped
            )
        assert row.retirement_status == RETIREMENT_UNVERIFIED
        assert "cancellation_requested_at" in json.loads(row.retirement_evidence)["missing_evidence"]

        async with db.get_session_context() as session:
            row = await BotRunRepository(session).finalize_bot_run_retirement(
                "bot-skip", skipped
            )
        assert row.retirement_status == RETIREMENT_UNVERIFIED
        ev = json.loads(row.retirement_evidence)
        assert ev["skip_order_cancellation"] is True
        assert ev["missing_evidence"] == ["cancellation_requested_at"]

    @pytest.mark.asyncio
    async def test_new_rows_default_unverified(self, db):
        """Schema default: rows never touched by the state machine are
        UNVERIFIED (fresh-schema ORM/server default)."""
        await seed_bot_run(db)
        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert run.retirement_evidence is None

    def test_legacy_rows_migrate_to_unverified(self, tmp_path):
        """CDX-R09: a legacy STOPPED row must land UNVERIFIED with no
        fabricated evidence — a server_default of 'VERIFIED' in the migration
        would silently bless every legacy stop.

        Phase 9 (CDX-013) replaced the ad-hoc startup ALTERs with versioned
        alembic migrations, so this now runs the REAL production migration
        path: a database at the deployed baseline (0001, which has no
        retirement columns — exactly production today) holding a legacy
        STOPPED row, then `alembic upgrade head`.
        """
        from alembic import command

        from database.migration_state import BASELINE_REVISION, alembic_config

        url = f"sqlite:///{(tmp_path / 'legacy.db').as_posix()}"
        command.upgrade(alembic_config(url), BASELINE_REVISION)

        engine = create_engine(url)
        with engine.begin() as conn:
            # The baseline has no retirement columns at all: that is what makes
            # this row genuinely legacy.
            cols = {c["name"] for c in inspect(engine).get_columns("bot_runs")}
            assert "retirement_status" not in cols
            conn.execute(text(
                "INSERT INTO bot_runs (bot_name, instance_name, deployed_at,"
                " strategy_type, strategy_name, run_status, deployment_status,"
                " account_name, stopped_at) "
                "VALUES ('legacy', 'inst-1', '2026-01-01', 'script', 's',"
                " 'STOPPED', 'DEPLOYED', 'acct-1', '2026-01-01 00:00:00')"
            ))

        command.upgrade(alembic_config(url), "head")

        with engine.begin() as conn:
            row = conn.execute(text(
                "SELECT retirement_status, retirement_evidence FROM bot_runs "
                "WHERE bot_name='legacy'"
            )).fetchone()
        assert row[0] == RETIREMENT_UNVERIFIED
        assert row[1] is None

    @pytest.mark.asyncio
    async def test_progressive_evidence_write_changes_no_status(self, db):
        await seed_bot_run(db, run_status="RUNNING")
        async with db.get_session_context() as session:
            await BotRunRepository(session).update_bot_run_retirement_evidence(
                "bot1", {"initiated_at": TS}
            )
        run = await fetch_run(db)
        assert run.run_status == "RUNNING"
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert evidence_of(run)["initiated_at"] == TS


# ===========================================================================
# Orchestrator: the state machine end-to-end (real DB, external stubs)
# ===========================================================================

FAST = RetirementTimeouts(
    stop_ack_timeout=0.05,
    quiescence_timeout=0.1,
    zero_open_orders_timeout=0.1,
    fill_drain_seconds=0.01,
    poll_interval=0.01,
)


class StubMQTT:
    """The MQTT broker/bot boundary — the unavoidable external. Replies are
    engine-shaped envelopes (see rpc_reply); the reply to the stop and those to
    the status ``before`` it and after it are independently controllable."""

    def __init__(self, published=True, stop_response=RPC_STOP_OK, status_response=RPC_STOP_COMPLETE,
                 before=RPC_STRATEGY_RUNNING):
        self.published = published
        self.before = before
        self.stop_response = stop_response
        self.status_response = status_response
        self.commands = []
        self.cleared = []

    async def publish_command_with_ack(
        self, bot_id, command, data, timeout=30.0, qos=1, on_published=None
    ):
        self.commands.append((bot_id, command, dict(data)))
        if not self.published:
            return {"published": False, "response": None}
        if on_published is not None:
            await on_published()
        if command == "stop":
            response = self.stop_response
        elif any(sent == "stop" for _, sent, _ in self.commands):
            response = self.status_response
        else:
            response = self.before
        return {"published": True, "response": response}

    def clear_bot_controller_reports(self, bot_id):
        pass

    def get_bot_controller_reports(self, bot_id):
        return {}

    def get_bot_logs(self, bot_id):
        return []

    def get_bot_error_logs(self, bot_id):
        return []

    def get_discovered_bots(self, timeout_seconds=30):
        return []

    def clear_bot_data(self, bot_id):
        self.cleared.append(bot_id)


class CrashDuringAckWaitMQTT(StubMQTT):
    """Publishes (on_published runs), then the process 'dies' mid-ack-wait —
    CDX-R06's stage-boundary interruption."""

    async def publish_command_with_ack(
        self, bot_id, command, data, timeout=30.0, qos=1, on_published=None
    ):
        answer = await super().publish_command_with_ack(bot_id, command, data, timeout, qos, on_published)
        if command == "stop":
            raise asyncio.CancelledError()
        return answer


def open_order(client_order_id, order_id="1", symbol="XMR/USDT", status="Active"):
    """An order as NonKYC lists it (the fields of the owner's account on 2026-12-24)."""
    return {"id": order_id, "userProvidedId": client_order_id, "status": status, "symbol": symbol}


class StubExchange:
    """The API's own connector of the account, at the boundary to the exchange. ``open_orders`` is what
    NonKYC has, and ``error`` what it answers instead. ``active_states`` are those that its filter
    "active" lets through; which ones the real filter does is not known here."""

    client_order_id_prefix = "HBOT"
    ignores_market = False

    def __init__(self, open_orders=(), error=None, active_states=("New", "Active", "Partly Filled")):
        self.open_orders = list(open_orders)
        self.error = error
        self.active_states = active_states
        self.asked = []

    async def exchange_symbol_associated_to_pair(self, trading_pair):
        return trading_pair.replace("-", "/")

    async def _api_get(self, path_url, params, is_auth_required):
        """As the exchange answered on 2026-12-24: it filters by ``market`` and takes no notice of ``symbol``, lists only
        active orders when it gets no status, and takes ``skip`` off inside ``limit``."""
        assert (path_url, is_auth_required) == ("/account/orders", True)
        if self.error is not None:
            raise self.error
        orders, status = self.open_orders, params.get("status", "active")
        assert status in ("active", "all")
        if "market" in params:
            wanted = params["market"].replace("_", "/")
            orders = [order for order in orders if order.get("symbol") in (wanted, None) or self.ignores_market]
        if status == "active":
            orders = [order for order in orders if order["status"] in self.active_states]
            self.asked.append(params.get("market"))
        return orders[:min(int(params.get("limit", 80)), 3000)][int(params.get("skip", 0)):]


class StubConnectorService:
    """Only what the retirement may use: the connectors that the API already has, and the names of those it could load."""

    def __init__(self, exchange):
        self.exchange = exchange

    def get_account_connectors(self, account_name):
        return {"nonkyc": self.exchange} if account_name == "acct" and self.exchange else {}

    def list_available_credentials(self, account_name):
        return []


class StubDockerManager:
    """The docker daemon boundary — the unavoidable external."""

    def __init__(self, exit_code=0, remove_success=True, status="exited", started_at="2020-01-01T00:00:00.123456789Z"):
        self.exit_code = exit_code
        self.remove_success = remove_success
        self.status = status
        self.started_at = started_at  # as Docker writes it, with nanoseconds
        self.stop_calls = []
        self.status_calls = []
        self.remove_calls = []

    def stop_container(self, name):
        self.stop_calls.append(name)

    def get_container_status(self, name):
        self.status_calls.append(name)
        return {
            "success": True,
            "state": {"status": self.status, "running": self.status == "running", "exit_code": self.exit_code,
                      "started_at": self.started_at},
        }

    def why_no_strategy_may_start(self, name):
        return None  # every bot here is behind the VPN; the real answer is tested in test_api_meets_the_bot.py

    def stop_for_removal(self, name):
        return {"success": True, "message": ""}

    def remove_container(self, name, force=True, started_at=None):
        self.remove_calls.append((name, force))
        return {"success": self.remove_success, "message": ""}


class CrashOnRemoveDocker(StubDockerManager):
    """The process 'dies' during container removal — after archive, before
    finalization (CDX-R06)."""

    def remove_container(self, name, force=True):
        raise asyncio.CancelledError()


class StubArchiver:
    """It does not call ``before_delete``. What the real one does with that is proven in test_proven_stop.py."""

    def __init__(self, fail=False):
        self.fail = fail
        self.archived = []

    def archive_locally(self, name, instance_dir, before_delete=None):
        if self.fail:
            raise RuntimeError("disk full")
        self.archived.append(name)

    def archive_and_upload(self, name, instance_dir, bucket_name=None, before_delete=None):
        self.archive_locally(name, instance_dir)


# The folder on the host that holds the bots/ of this API. The daemon names a mount by that path,
# and the API itself sees the same folder under another one.
HOST_BOTS_PATH = os.path.abspath("/volume1/hb")


@pytest.fixture(autouse=True)
def host_bots_path(monkeypatch):
    """Every module that uses make_orchestrator needs this one as well."""
    monkeypatch.setenv("BOTS_PATH", HOST_BOTS_PATH)


def docker_container(name, image="hummingbot/hummingbot:latest", project=None, by_api=True, host=HOST_BOTS_PATH,
                     conf="/home/hummingbot/conf"):
    """A container as docker-py shows it. Without ``image`` its image has lost its tag. One that
    this API created has the folders of its instance mounted, under their path on the host."""
    instance = os.path.join(host, "bots", "instances", name)
    mounts = [{"Type": "bind", "Source": os.path.join(instance, "data"), "Destination": "/home/hummingbot/data"},
              {"Type": "bind", "Source": os.path.join(instance, "conf"), "Destination": conf}]
    return SimpleNamespace(
        name=name,
        status="running",
        image=SimpleNamespace(tags=[image] if image else []),
        labels={} if project is None else {"com.docker.compose.project": project},
        attrs={"Mounts": mounts if by_api else []},
    )


class StubDockerClient:
    """The daemon's containers, which the orchestrator looks up by name."""

    def __init__(self, containers):
        self.by_key = {container.name: container for container in containers}
        self.containers = SimpleNamespace(get=self._get, list=lambda: list(self.by_key.values()))

    def _get(self, key):
        if key not in self.by_key:
            raise NotFound(f"No such container: {key}")
        return self.by_key[key]


def make_orchestrator(db, mqtt, containers=("bot1",), exchange=None):
    """An orchestrator with one active bot in each of ``containers`` (names or containers). Without
    another ``exchange`` no order is open."""
    containers = [docker_container(c) if isinstance(c, str) else c for c in containers]
    with patch("docker.from_env", return_value=MagicMock()):
        orch = BotsOrchestrator(
            broker_host="localhost",
            broker_port=1883,
            broker_username="u",
            broker_password="p",
            db_manager=db,
            connector_service=StubConnectorService(exchange or StubExchange()),
        )
    orch.docker_client = StubDockerClient(containers)
    orch.mqtt_manager = mqtt
    for container in containers:
        orch.active_bots[container.name] = {"bot_name": container.name, "status": "connected", "source": "docker"}
    return orch


async def run_fsm(orch, docker_mgr, archiver, skip_order_cancellation=False, timeouts=FAST,
                  bot_name="bot1", archive_locally=True):
    await orch.stop_and_archive_bot(
        bot_name=bot_name,
        skip_order_cancellation=skip_order_cancellation,
        archive_locally=archive_locally,
        s3_bucket=None,
        docker_manager=docker_mgr,
        bot_archiver=archiver,
        retirement_timeouts=timeouts,
    )


@pytest.fixture
def bots_dir(tmp_path, monkeypatch):
    """An empty bots/ tree in the working directory, as the API sees it."""
    monkeypatch.chdir(tmp_path)
    for folder in ("instances", "archived"):
        (tmp_path / "bots" / folder).mkdir(parents=True)
    return tmp_path / "bots"


def make_deployment_files(bots_dir, name, controllers, account="acct"):
    """What a deployment of ``controllers`` writes besides their own files: the script config that names them, and the
    bot's copy of the account's connector file."""
    conf = bots_dir / "instances" / name / "conf"
    for folder in (conf / "scripts", conf / "connectors", bots_dir / "credentials" / account / "connectors"):
        folder.mkdir(parents=True, exist_ok=True)
    (conf / "scripts" / f"{name}.yml").write_text(yaml.safe_dump({
        "script_file_name": "v2_with_controllers.py", "controllers_config": controllers}))
    for connectors in (conf / "connectors", bots_dir / "credentials" / account / "connectors"):
        (connectors / "nonkyc.yml").write_text("connector: nonkyc\n")


def make_instance(bots_dir, name, account="acct"):
    """The instance folder that the container ``name`` runs on, with a controller that trades XMR-USDT."""
    folder = bots_dir / "instances" / name / "conf" / "controllers"
    folder.mkdir(parents=True)
    (folder / "ladder.yml").write_text(yaml.safe_dump({
        "id": "ladder", "controller_name": "pmm_simple", "connector_name": "nonkyc", "trading_pair": "XMR-USDT"}))
    make_deployment_files(bots_dir, name, ["ladder.yml"], account)


@pytest.fixture
def bot1_folder(bots_dir):
    make_instance(bots_dir, "bot1")


@pytest.mark.usefixtures("bot1_folder")
class TestStopAndArchiveStateMachine:
    @pytest.mark.asyncio
    async def test_happy_path_persists_verified(self, db):
        """All postconditions confirmable → STOPPED + ARCHIVED + VERIFIED with
        every SPEC evidence stage stamped."""
        await seed_bot_run(db)
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt)
        dockermgr = StubDockerManager(exit_code=0)
        archiver = StubArchiver()

        await run_fsm(orch, dockermgr, archiver, skip_order_cancellation=False)

        run = await fetch_run(db)
        assert run.run_status == "STOPPED"
        assert run.deployment_status == "ARCHIVED"
        assert run.retirement_status == RETIREMENT_VERIFIED
        ev = evidence_of(run)
        for key in SPEC_REQUIRED_EVIDENCE:
            assert ev.get(key) is not None, f"evidence {key} missing on the happy path"
        assert ev["cancellation_requested_at"] is not None
        assert ev["skip_order_cancellation"] is False
        assert ev["container_exit_code"] == 0
        # The status is asked for before the stop, which tells its record from an older one. The stop
        # carried the cancellation flag, and a later status confirmed that it is complete.
        assert mqtt.commands == [
            ("bot1", "status", {"async_backend": True}),
            ("bot1", "stop", {"skip_order_cancellation": False, "async_backend": True}),
            ("bot1", "status", {"async_backend": True}),
        ]
        assert ev["stop_record"] == {
            "stop_complete": True, "bot_run_id": "run-1", "cancel_failures": 0, "in_flight_orders": 0}
        assert orch.connector_service.exchange.asked == ["XMR/USDT"] * 2  # and again after the drain
        assert archiver.archived == ["bot1"]

    @pytest.mark.asyncio
    async def test_no_stop_ack_is_unverified(self, db):
        """Published but never acknowledged: publish success is not evidence
        (CDX-005) — the run must finalize UNVERIFIED."""
        await seed_bot_run(db)
        # Broker took it; bot fully silent (stop AND status).
        orch = make_orchestrator(db, StubMQTT(before=None, stop_response=None, status_response=None))

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.run_status == "STOPPED"
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("stop_requested_at") is not None
        assert ev.get("stop_ack_at") is None
        assert "stop_ack_at" in ev["missing_evidence"]

    @pytest.mark.asyncio
    async def test_error_stop_reply_is_not_an_ack(self, db):
        """CDX-R01: a bot reply with an ERROR status (the engine's stop
        handler raised) is NOT a stop acknowledgement."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT(stop_response=RPC_STOP_ERROR))

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("stop_ack_at") is None
        assert "stop_ack_at" in ev["missing_evidence"]

    @pytest.mark.asyncio
    async def test_malformed_stop_reply_is_not_an_ack(self, db):
        """CDX-R01: a reply that is not the engine's envelope (bare dict, no
        'data') is malformed and never an acknowledgement."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT(stop_response={"status": 200, "msg": ""}))

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("stop_ack_at") is None

    @pytest.mark.asyncio
    async def test_no_quiescence_never_verifies(self, db):
        """CDX-R01/R02/R03: the bot accepts the stop (scheduling ack) but
        never reports the strategy gone. Quiescence stays unconfirmed, the
        zero-open-orders stage is NEVER stamped (even though the exchange would
        show no open order), and a clean exit code does NOT become state-flush
        evidence. UNVERIFIED."""
        await seed_bot_run(db)
        orch = make_orchestrator(
            db, StubMQTT(stop_response=RPC_STOP_OK, status_response=RPC_STRATEGY_RUNNING)
        )

        await run_fsm(orch, StubDockerManager(exit_code=0), StubArchiver())

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("stop_ack_at") is not None  # accepted...
        assert ev.get("quiescence_confirmed_at") is None  # ...but never completed
        assert ev["quiescence_basis"] == "timeout"
        assert ev.get("zero_open_orders_confirmed_at") is None
        assert ev["zero_open_orders_basis"] == "quiescence_unconfirmed"
        assert ev["container_exit_code"] == 0
        assert ev.get("state_flushed_at") is None  # exit 0 alone is not a flush
        for key in ("quiescence_confirmed_at", "zero_open_orders_confirmed_at", "state_flushed_at"):
            assert key in ev["missing_evidence"]

    @pytest.mark.asyncio
    async def test_open_orders_timeout_is_unverified(self, db):
        """The exchange keeps showing an order of the bot for the whole bounded
        poll → the zero-open-orders stage stays unconfirmed → UNVERIFIED, with
        the remaining count recorded. Archival still proceeds (spec: allowed,
        just never verified). The API's own order table is empty all the time:
        a bot writes its orders elsewhere."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT(), exchange=StubExchange([open_order("HBOT-1")]))

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.deployment_status == "ARCHIVED"
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("zero_open_orders_confirmed_at") is None
        assert ev["zero_open_orders_basis"] == "timeout"
        assert ev["open_orders_remaining"] == 1
        assert "zero_open_orders_confirmed_at" in ev["missing_evidence"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("orders, is_read", [
        # As the exchange answered on 2026-12-25 after a clean stop: one filled order three times, word for word
        ([open_order("HBOT-1", status="Filled")] * 3 + [open_order("HBOT-2", "2", status="Cancelled")], True),
        ([open_order("HBOT-1", status="Filled"), open_order("HBOT-2", status="Filled")], False),
        ([open_order("HBOT-1", status="Filled"), open_order("HBOT-1", status="Active")], False),
        ([open_order("HBOT-1", status="Active")] * 2, False),
        ([open_order(None, status="Active")] * 2, False),
        # A full answer can lack an order that the second row has pushed out
        ([open_order("HBOT-1", status="Filled")] * 3000, False),
    ])
    async def test_only_a_finished_order_may_be_listed_twice(self, db, orders, is_read):
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT(), exchange=StubExchange([dict(order) for order in orders]))

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        ev = evidence_of(run)
        assert (ev.get("zero_open_orders_confirmed_at") is not None) == is_read
        assert {failed["error"] for failed in ev.get("failed_reads", [])} == (set() if is_read else {"ValueError"})
        if not is_read:
            assert run.retirement_status == RETIREMENT_UNVERIFIED

    @pytest.mark.asyncio
    async def test_an_account_without_a_connector_fails_closed(self, db):
        """Without a connector of the account the exchange cannot be asked at
        all — silence is never read as zero."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())
        orch.connector_service.exchange = None

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("zero_open_orders_confirmed_at") is None
        assert "no connector 'nonkyc' for the account 'acct'" in ev["zero_open_orders_basis"]

    @pytest.mark.asyncio
    async def test_dirty_container_exit_is_unverified(self, db):
        """Exit code != 0: the process died dirty — state_flush stays
        unconfirmed even though quiescence was confirmed."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())

        await run_fsm(orch, StubDockerManager(exit_code=137), StubArchiver())

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("quiescence_confirmed_at") is not None
        assert ev.get("process_exited_at") is not None
        assert ev["container_exit_code"] == 137
        assert ev.get("state_flushed_at") is None
        assert "state_flushed_at" in ev["missing_evidence"]

    @pytest.mark.asyncio
    async def test_publish_failure_leaves_row_untouched(self, db):
        """The stop request never reached the broker: the bot may still be
        trading. No STOPPED write, no container stop — fully fail-closed.
        (Mutation this catches: restoring the old write-STOPPED-before-stop
        at the top of stop_and_archive_bot.)"""
        await seed_bot_run(db, run_status="RUNNING")
        orch = make_orchestrator(db, StubMQTT(published=False))
        dockermgr = StubDockerManager()

        await run_fsm(orch, dockermgr, StubArchiver())

        run = await fetch_run(db)
        assert run.run_status == "RUNNING"  # untouched
        assert run.stopped_at is None
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert dockermgr.stop_calls == []  # container never touched
        assert evidence_of(run)["failure"].startswith("stop command could not be published")

    @pytest.mark.asyncio
    async def test_crash_during_ack_wait_preserves_stop_requested(self, db):
        """CDX-R06: a crash while waiting for the bot's stop reply must not
        lose the fact the stop was PUBLISHED — stop_requested_at is persisted
        at the publish boundary, before the ack wait."""
        await seed_bot_run(db, run_status="RUNNING")
        orch = make_orchestrator(db, CrashDuringAckWaitMQTT())

        with pytest.raises(asyncio.CancelledError):
            await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert run.run_status == "RUNNING"  # no premature terminal write
        assert run.stopped_at is None
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("stop_requested_at") is not None  # survived the crash
        assert ev.get("cancellation_requested_at") is not None

    @pytest.mark.asyncio
    async def test_crash_during_removal_preserves_archive_evidence(self, db):
        """CDX-R06: a crash during container removal (after a successful
        archive, before finalization) must not lose the archive evidence —
        archived_at is persisted before the removal stage."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())

        with pytest.raises(asyncio.CancelledError):
            await run_fsm(orch, CrashOnRemoveDocker(), StubArchiver())

        run = await fetch_run(db)
        assert run.run_status != "STOPPED"  # finalization never ran
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("archived_at") is not None  # persisted BEFORE removal

    @pytest.mark.asyncio
    async def test_skip_order_cancellation_is_recorded_and_never_verified(self, db):
        """skip=True is recorded in the evidence. The caller asked the bot to
        leave its orders, so the run is not verified, not even when the exchange
        shows none (API-3.2)."""
        await seed_bot_run(db)
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt)

        await run_fsm(orch, StubDockerManager(), StubArchiver(), skip_order_cancellation=True)

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev["skip_order_cancellation"] is True
        assert ev.get("cancellation_requested_at") is None  # never requested
        assert ev.get("zero_open_orders_confirmed_at") is not None
        assert ev["missing_evidence"] == ["cancellation_requested_at"]  # the only reason
        [stop] = [data for _, command, data in mqtt.commands if command == "stop"]
        assert stop["skip_order_cancellation"] is True

    @pytest.mark.asyncio
    async def test_archive_failure_is_unverified(self, db):
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())

        await run_fsm(orch, StubDockerManager(), StubArchiver(fail=True))

        run = await fetch_run(db)
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev.get("archived_at") is None
        assert "archived_at" in ev["missing_evidence"]
        assert "disk full" in ev["archive_error"]

    @pytest.mark.asyncio
    async def test_remove_failure_finalizes_error_unverified(self, db):
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())

        await run_fsm(orch, StubDockerManager(remove_success=False), StubArchiver())

        run = await fetch_run(db)
        assert run.run_status == "ERROR"
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert run.deployment_status == "DEPLOYED"  # never archived

    @pytest.mark.asyncio
    async def test_serialized_run_exposes_retirement_fields(self, db):
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())
        await run_fsm(orch, StubDockerManager(), StubArchiver())

        runs = await orch.get_bot_runs(bot_name="bot1")
        assert runs[0]["retirement_status"] == RETIREMENT_VERIFIED
        assert isinstance(runs[0]["retirement_evidence"], dict)
        assert runs[0]["retirement_evidence"]["initiated_at"]


# ===========================================================================
# One name for a bot (API-2.1)
# ===========================================================================

@pytest.fixture
def no_sleep(monkeypatch):
    """The container gets ten attempts with two seconds between them."""
    async def instant(_seconds):
        return None

    monkeypatch.setattr("services.bots_orchestrator.asyncio.sleep", instant)


class TestOneName:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("requested, container", [
        ("bot1", "bot1"),
        ("bot1", "hummingbot-bot1"),
        ("hummingbot-bot1", "bot1"),
    ], ids=["exact", "prefix_added", "prefix_removed"])
    async def test_every_step_uses_the_name_of_the_container(self, db, bots_dir, requested, container):
        """The run, the MQTT commands, the container, the purse journal and, with the real archiver,
        the folder."""
        from test_purse_readmodel import build_instance, comprehensive_purse, history

        build_instance(bots_dir.parent, name=container, purse_payload=comprehensive_purse())
        run_id = await seed_bot_run(db, bot_name=container)
        mqtt, dockermgr = StubMQTT(), StubDockerManager()
        orch = make_orchestrator(db, mqtt, containers=[container])

        await run_fsm(orch, dockermgr, BotArchiver(), bot_name=requested)

        run = await fetch_run(db, container)
        assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_VERIFIED
        ev = evidence_of(run)
        assert (ev["requested_name"], ev["container_name"]) == (requested, container)
        assert json.loads(run.final_status)["status"] == "stopped"  # and not "not_found"
        assert {bot_id for bot_id, _, _ in mqtt.commands} == {container}
        # Seen to exit, and looked at once more before the archive and before the folder goes.
        assert (dockermgr.stop_calls, dockermgr.status_calls) == ([container], [container] * 3)
        assert dockermgr.remove_calls == [(container, False)]
        assert [outcome["decision"] for outcome in ev["purse_snapshots"]] == ["harvested"]
        [snapshot] = await history(db)
        assert (snapshot.source_instance_name, snapshot.source_bot_run_id) == (container, run_id)
        assert os.listdir(bots_dir / "archived") == [container]
        assert os.listdir(bots_dir / "instances") == []
        assert mqtt.cleared == [container]
        assert (orch.active_bots, orch.stopping_bots) == ({}, set())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("requested, containers, folders, reason", [
        ("bot1", ["another"], ["another"], "manages no container"),
        ("hummingbot-bot1", ["bot1", "hummingbot-hummingbot-bot1"], ["bot1", "hummingbot-hummingbot-bot1"],
         "Several containers match"),
        ("postgres", [docker_container("hummingbot-postgres", image="postgres:16", by_api=False)], [],
         "manages no container"),
        # Somebody started it by hand. It is in the active list, but this API did not create it.
        ("bot1", [docker_container("bot1", by_api=False)], [], "manages no container"),
        # The folder of a bot that is gone stays, and something else can get its name.
        ("bot1", [docker_container("bot1", image="postgres:16", by_api=False)], ["bot1"], "manages no container"),
        ("bot1", [docker_container("bot1", image=None, by_api=False)], ["bot1"], "manages no container"),
        # Another installation on the same daemon, without a label, has an instance of the same name.
        ("bot1", [docker_container("bot1", host=os.path.abspath("/volume2/hb"))], ["bot1"], "manages no container"),
        ("bot1", [docker_container("hummingbot-bot1", host=os.path.join(HOST_BOTS_PATH, "old"))], ["hummingbot-bot1"],
         "manages no container"),
        # The folder is mounted, but not as the one that a bot runs on: a backup, for example.
        ("bot1", [docker_container("bot1", conf="/backup")], ["bot1"], "manages no container"),
        # The removal failed after the archive. The other bot is not what this name means.
        ("bot1", ["bot1", "hummingbot-bot1"], ["hummingbot-bot1"], "'bot1' has no folder"),
        # The label of another stack counts, whatever folder has the same name here.
        ("bot1", [docker_container("hummingbot-bot1", project="other_stack")], ["hummingbot-bot1"],
         "manages no container"),
        ("bot1", [docker_container("bot1", image=None, project="other_stack")], ["bot1"], "manages no container"),
    ], ids=["none", "several", "not_a_bot", "no_folder", "old_folder_of_another_image", "old_folder_without_tag",
            "other_installation", "other_installation_with_prefix", "folder_mounted_elsewhere",
            "folder_already_archived", "other_stack", "other_stack_without_tag"])
    async def test_an_unclear_name_touches_nothing(self, db, bots_dir, requested, containers, folders, reason):
        for folder in folders:
            (bots_dir / "instances" / folder).mkdir()
        await seed_bot_run(db, bot_name="bot1", run_status="RUNNING")
        await seed_bot_run(db, bot_name="hummingbot-bot1", run_status="RUNNING")
        mqtt, dockermgr, archiver = StubMQTT(), StubDockerManager(), StubArchiver()
        orch = make_orchestrator(db, mqtt, containers=containers)
        orch._compose_project = "this_stack"
        active_before = dict(orch.active_bots)

        with pytest.raises(BotNameError, match=reason):
            await orch.resolve_bot_name(requested)
        await run_fsm(orch, dockermgr, archiver, bot_name=requested)

        assert (mqtt.commands, mqtt.cleared) == ([], [])
        assert (dockermgr.stop_calls, dockermgr.remove_calls, archiver.archived) == ([], [], [])
        assert (orch.active_bots, orch.stopping_bots) == (active_before, set())
        for name in ("bot1", "hummingbot-bot1"):
            run = await fetch_run(db, name)
            assert (run.run_status, run.stopped_at, run.retirement_evidence) == ("RUNNING", None, None)

    @pytest.mark.asyncio
    async def test_an_exact_name_wins_over_the_prefix(self, db, bots_dir):
        orch = make_orchestrator(db, StubMQTT(), containers=["bot1", "hummingbot-bot1"])
        for name in ("bot1", "hummingbot-bot1"):
            (bots_dir / "instances" / name).mkdir()
        for name in ("bot1", "hummingbot-bot1"):
            assert await orch.resolve_bot_name(name) == name

    @pytest.mark.asyncio
    async def test_a_name_that_only_mqtt_knows_does_not_hide_the_one_match(self, db, bots_dir):
        """The entry of a bot that is gone stays in the active list for 30 seconds."""
        (bots_dir / "instances" / "hummingbot-bot1").mkdir()
        orch = make_orchestrator(db, StubMQTT(), containers=["hummingbot-bot1"])
        orch.active_bots["bot1"] = {"bot_name": "bot1", "status": "connected", "source": "mqtt"}
        assert await orch.resolve_bot_name("bot1") == "hummingbot-bot1"

    @pytest.mark.asyncio
    async def test_the_route_retires_the_bot_that_its_answer_names(self, db, bots_dir, no_sleep):
        """The name is resolved once. Between the answer and the task a container turns up that has
        exactly the given name: a second look would take that one, which nobody asked to stop."""
        make_instance(bots_dir, "hummingbot-bot1")
        await seed_bot_run(db, bot_name="hummingbot-bot1")
        mqtt, dockermgr = StubMQTT(), StubDockerManager()
        orch = make_orchestrator(db, mqtt, containers=["hummingbot-bot1"])
        tasks = BackgroundTasks()
        answer = await stop_and_archive_endpoint(
            bot_name="bot1", background_tasks=tasks, archive_locally=True,
            s3_bucket=None, bots_manager=orch, docker_manager=dockermgr, bot_archiver=StubArchiver())
        assert answer["details"]["container_name"] == "hummingbot-bot1"

        (bots_dir / "instances" / "bot1").mkdir()
        orch.docker_client.by_key["bot1"] = docker_container("bot1")
        orch.active_bots["bot1"] = {"bot_name": "bot1", "status": "connected", "source": "docker"}
        assert await orch.resolve_bot_name("bot1") == "bot1"
        await tasks()

        assert {bot_id for bot_id, _, _ in mqtt.commands} == {"hummingbot-bot1"}
        assert (dockermgr.stop_calls, dockermgr.remove_calls) == (["hummingbot-bot1"], [("hummingbot-bot1", False)])
        assert list(orch.active_bots) == ["bot1"]
        # The caller said nothing about the orders, so the bot cancels them (API-3.2).
        assert [data["skip_order_cancellation"] for _, command, data in mqtt.commands if command == "stop"] == [False]
        run = await fetch_run(db, "hummingbot-bot1")
        assert run.retirement_status == RETIREMENT_VERIFIED
        ev = evidence_of(run)
        assert (ev["requested_name"], ev["container_name"]) == ("bot1", "hummingbot-bot1")

    @pytest.mark.asyncio
    async def test_docker_that_does_not_answer_is_not_a_missing_container(self, db):
        orch = make_orchestrator(db, StubMQTT())
        orch.docker_client.containers.get = MagicMock(side_effect=DockerException("socket details"))

        with pytest.raises(BotNameError, match="Docker could not be asked") as exc:
            await orch.resolve_bot_name("bot1")
        assert "socket details" not in str(exc.value)

    @pytest.mark.asyncio
    async def test_a_folder_that_cannot_be_read_is_not_a_missing_one(self, db, bots_dir, monkeypatch):
        """One error of the disk must not turn "bot1" into a request for the other bot."""
        for name in ("bot1", "hummingbot-bot1"):
            (bots_dir / "instances" / name).mkdir()
        await seed_bot_run(db, bot_name="hummingbot-bot1", run_status="RUNNING")
        mqtt, dockermgr = StubMQTT(), StubDockerManager()
        orch = make_orchestrator(db, mqtt, containers=["bot1", "hummingbot-bot1"])
        real_stat = os.stat

        def failing_stat(path, *args, **kwargs):
            if os.path.basename(str(path)) == "bot1":
                raise PermissionError("private detail")
            return real_stat(path, *args, **kwargs)

        monkeypatch.setattr(os, "stat", failing_stat)

        with pytest.raises(BotNameError, match="'bot1' could not be checked") as exc:
            await orch.resolve_bot_name("bot1")
        assert "private detail" not in str(exc.value)
        await run_fsm(orch, dockermgr, StubArchiver())

        assert (mqtt.commands, dockermgr.stop_calls, dockermgr.remove_calls) == ([], [], [])
        assert (await fetch_run(db, "hummingbot-bot1")).retirement_evidence is None

    @pytest.mark.asyncio
    async def test_a_second_request_does_not_move_on_to_another_bot(self, db, bots_dir, monkeypatch):
        """The archive takes the folder of "bot1" away and the removal its container, and the
        retirement still has something to write after each. A request that comes then finds only
        "hummingbot-bot1", which nobody asked to stop."""
        for name in ("bot1", "hummingbot-bot1"):
            make_instance(bots_dir, name)
            await seed_bot_run(db, bot_name=name, run_status="RUNNING")
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt, containers=["bot1", "hummingbot-bot1"])

        class RemovingDocker(StubDockerManager):
            def remove_container(self, name, force=True):
                del orch.docker_client.by_key[name]
                return super().remove_container(name, force)

        dockermgr = RemovingDocker()
        seen = {}

        def with_a_second_request(real_write):
            async def write(repo_self, *args, **kwargs):
                left = ((bots_dir / "instances" / "bot1").is_dir(), "bot1" in orch.docker_client.by_key)
                tasks = BackgroundTasks()
                answer = await stop_and_archive_endpoint(
                    bot_name="bot1", background_tasks=tasks, skip_order_cancellation=True, archive_locally=True,
                    s3_bucket=None, bots_manager=orch, docker_manager=dockermgr, bot_archiver=BotArchiver())
                seen[left] = (answer["status"], answer["message"], len(tasks.tasks))
                return await real_write(repo_self, *args, **kwargs)
            return write

        for method in ("update_bot_run_retirement_evidence", "finalize_bot_run_retirement"):
            monkeypatch.setattr(BotRunRepository, method, with_a_second_request(getattr(BotRunRepository, method)))

        await run_fsm(orch, dockermgr, BotArchiver())

        refused = ("error", "Bot 'bot1' is already being stopped and archived.", 0)
        assert seen == {(True, True): refused, (False, True): refused, (False, False): refused}
        assert {bot_id for bot_id, _, _ in mqtt.commands} == {"bot1"}
        assert (dockermgr.stop_calls, dockermgr.remove_calls) == (["bot1"], [("bot1", False)])
        assert list(orch.active_bots) == ["hummingbot-bot1"]
        assert (await fetch_run(db, "bot1")).retirement_status == RETIREMENT_VERIFIED
        assert (await fetch_run(db, "hummingbot-bot1")).run_status == "RUNNING"

    @pytest.mark.asyncio
    async def test_a_bot_that_is_being_retired_still_counts_as_a_match(self, db, bots_dir):
        """Its container is already gone. Without it the other bot would be the only match."""
        (bots_dir / "instances" / "hummingbot-hummingbot-bot1").mkdir()
        orch = make_orchestrator(db, StubMQTT(), containers=["hummingbot-hummingbot-bot1"])
        orch.set_bot_stopping("bot1")
        with pytest.raises(BotNameError, match="Several containers match"):
            await orch.resolve_bot_name("hummingbot-bot1")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("image", [None, "registry.example/ladder:1"], ids=["no_tag", "own_name"])
    async def test_an_instance_folder_marks_a_bot_whose_image_lost_its_tag(self, db, bots_dir, image):
        """That is every running bot after its image was built again under the same tag. A deployment
        may also name any other image."""
        orch = make_orchestrator(db, StubMQTT(), containers=[docker_container("bot1", image=image)])
        with pytest.raises(BotNameError):
            await orch.resolve_bot_name("bot1")

        (bots_dir / "instances" / "bot1").mkdir()
        assert await orch.resolve_bot_name("bot1") == "bot1"

    @pytest.mark.asyncio
    async def test_a_container_that_the_deployment_starts_is_managed(self, db, bot1_folder):
        """The mounts are those that the real deployment asks Docker for, so the two cannot drift."""
        service = DockerService.__new__(DockerService)
        service.client = with_vpn(MagicMock())
        answer = service._run_instance_container(
            SimpleNamespace(image="own/image:1", script_config=None, headless=False), HOST_BOTS_PATH, "bot1",
            os.path.join("bots", "instances", "bot1"), None, VPN_ID)
        assert answer["success"] is True
        started = service.client.containers.create.call_args.kwargs
        container = docker_container(started["name"], image=None)
        container.attrs = {"Mounts": [
            {"Type": "bind", "Source": source, "Destination": target["bind"]}
            for source, target in started["volumes"].items()]}

        orch = make_orchestrator(db, StubMQTT(), containers=[container])
        assert await orch.resolve_bot_name("bot1") == "bot1"
        assert orch._sync_get_active_containers() == ["bot1"]

    @pytest.mark.asyncio
    async def test_the_id_of_a_container_is_not_a_name(self, db, bot1_folder):
        """The daemon answers to an id as well, but no folder, topic or run has that name."""
        orch = make_orchestrator(db, StubMQTT())
        orch.docker_client.by_key["c0ffee"] = orch.docker_client.by_key["bot1"]
        with pytest.raises(BotNameError):
            await orch.resolve_bot_name("c0ffee")


# ===========================================================================
# A run is stopped, and a bot is gone, only when that is known (API-2.1)
# ===========================================================================

class StopRaisesDocker(StubDockerManager):
    def stop_container(self, name):
        raise RuntimeError("daemon gone")


class RemoveRaisesDocker(StubDockerManager):
    def remove_container(self, name, force=True):
        raise RuntimeError("daemon gone")


class RestartableDocker(StubDockerManager):
    """One container. As with the real daemon, it can be started again, and it is not removed without
    force while it runs. ``silent_from`` is the look at its status from which on Docker has no answer."""

    def __init__(self, silent_from=None):
        super().__init__()
        self.silent_from = silent_from

    def start_container(self, name):
        self.status = "running"
        return {"success": True, "message": ""}

    def get_container_status(self, name):
        answer = super().get_container_status(name)
        if self.silent_from is not None and len(self.status_calls) >= self.silent_from:
            return {"success": False, "error": "docker_error", "message": ""}
        return answer

    def remove_container(self, name, force=True):
        answer = super().remove_container(name, force)
        if self.status == "running" and not force:
            return {"success": False, "error": "docker_error", "message": ""}
        return answer

    def clean_exited_containers(self):
        return {"success": True, "message": ""}


@pytest.mark.usefixtures("bot1_folder")
class TestOnlyWhatIsKnown:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("mqtt, dockermgr, failure", [
        (StubMQTT(published=False), StubDockerManager(), "could not be published"),
        (StubMQTT(), StubDockerManager(status="running"), "did not exit after 10 stop attempts"),
        (StubMQTT(), StopRaisesDocker(), "daemon gone"),
    ], ids=["not_published", "still_running", "exception"])
    async def test_a_bot_that_may_still_run_stays_active(self, db, no_sleep, mqtt, dockermgr, failure):
        await seed_bot_run(db, run_status="RUNNING")
        orch = make_orchestrator(db, mqtt)
        archiver = StubArchiver()

        await run_fsm(orch, dockermgr, archiver)

        run = await fetch_run(db)
        assert (run.run_status, run.stopped_at, run.error_message) == ("RUNNING", None, None)
        assert (run.deployment_status, run.retirement_status) == ("DEPLOYED", RETIREMENT_UNVERIFIED)
        assert failure in evidence_of(run)["failure"]
        assert (archiver.archived, dockermgr.remove_calls) == ([], [])
        assert "bot1" in orch.active_bots
        assert mqtt.cleared == []
        assert orch.stopping_bots == set()

    @pytest.mark.asyncio
    async def test_a_misconfigured_timeout_does_not_end_the_run(self, db, monkeypatch):
        monkeypatch.setenv("RETIREMENT_POLL_INTERVAL_S", "soon")
        await seed_bot_run(db, run_status="RUNNING")
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt)

        await run_fsm(orch, StubDockerManager(), StubArchiver(), timeouts=None)

        run = await fetch_run(db)
        assert (run.run_status, run.stopped_at) == ("RUNNING", None)
        assert "soon" in evidence_of(run)["failure"]
        assert mqtt.commands == []
        assert "bot1" in orch.active_bots

    @pytest.mark.asyncio
    async def test_an_exception_after_the_exit_ends_the_run_unverified(self, db):
        await seed_bot_run(db)
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt)

        await run_fsm(orch, RemoveRaisesDocker(), StubArchiver())

        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("ERROR", "DEPLOYED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert run.stopped_at is not None
        assert "daemon gone" in run.error_message
        assert evidence_of(run)["archived_at"] is not None  # the evidence so far
        assert "bot1" not in orch.active_bots
        assert mqtt.cleared == ["bot1"]

    @pytest.mark.asyncio
    async def test_a_failed_archive_keeps_the_container(self, db):
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())
        dockermgr = StubDockerManager()

        await run_fsm(orch, dockermgr, StubArchiver(fail=True))

        assert dockermgr.remove_calls == []
        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("ERROR", "DEPLOYED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert "container was kept" in run.error_message and "disk full" in run.error_message
        assert evidence_of(run)["container_kept"] is True
        assert "bot1" not in orch.active_bots  # it has exited

    @pytest.mark.asyncio
    async def test_an_upload_without_credentials_is_a_failed_archive(self, db, bots_dir):
        """The real archiver logged this and returned as after an upload."""
        await seed_bot_run(db)
        archiver = BotArchiver()
        archiver.s3 = SimpleNamespace(upload_file=MagicMock(side_effect=NoCredentialsError()))
        dockermgr = StubDockerManager()

        await run_fsm(make_orchestrator(db, StubMQTT()), dockermgr, archiver, archive_locally=False)

        assert archiver.s3.upload_file.call_count == 1
        assert dockermgr.remove_calls == []
        ev = evidence_of(await fetch_run(db))
        assert ev.get("archived_at") is None
        assert ev["container_kept"] is True
        assert (bots_dir / "instances" / "bot1").is_dir()

    @pytest.mark.asyncio
    async def test_a_failed_evidence_write_leaves_the_run_unverified(self, db, monkeypatch):
        """Only the write after the archive fails. The retirement goes on, and the next write says
        what happened, without the text of the error: that can contain an address."""
        await seed_bot_run(db, run_status="RUNNING")
        real_write = BotRunRepository.update_bot_run_retirement_evidence

        async def write(repo_self, bot_name, evidence):
            if evidence.get("archived_at"):
                raise RuntimeError("private detail")
            return await real_write(repo_self, bot_name, evidence)

        monkeypatch.setattr(BotRunRepository, "update_bot_run_retirement_evidence", write)
        dockermgr = StubDockerManager()

        await run_fsm(make_orchestrator(db, StubMQTT()), dockermgr, StubArchiver())

        assert dockermgr.remove_calls == [("bot1", False)]
        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert "missing_evidence" not in ev  # the failed write is the only reason
        assert [failed["error"] for failed in ev["failed_writes"]] == ["RuntimeError"]
        assert "private detail" not in run.retirement_evidence

    @pytest.mark.asyncio
    async def test_a_failed_read_of_the_orders_leaves_the_run_unverified(self, db):
        """Only the first question about the orders fails. The next one confirms that none is open, so
        the evidence is complete, but an exception anywhere ends unverified."""
        await seed_bot_run(db, run_status="RUNNING")
        errors = [RuntimeError("private detail")]

        class Exchange(StubExchange):
            async def _api_get(self, *args, **kwargs):
                if errors:
                    raise errors.pop()
                return await super()._api_get(*args, **kwargs)

        orch = make_orchestrator(db, StubMQTT(), exchange=Exchange())

        await run_fsm(orch, StubDockerManager(), StubArchiver())

        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev["zero_open_orders_confirmed_at"] is not None
        assert "missing_evidence" not in ev  # the failed read is the only reason
        assert [failed["error"] for failed in ev["failed_reads"]] == ["RuntimeError"]
        assert "private detail" not in run.retirement_evidence

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fails_at, call", [
        (0, "stop_container"), (1, "get_container_status"), (3, "remove_container"),
    ])
    async def test_a_failed_call_to_docker_leaves_the_run_unverified(self, db, no_sleep, fails_at, call):
        """The real DockerService catches the exception of the daemon and answers with a failure. The
        next attempt succeeds, so the evidence is complete, but an exception anywhere ends unverified."""
        await seed_bot_run(db, run_status="RUNNING")
        container = MagicMock(status="exited", attrs={"State": {"ExitCode": 0, "StartedAt": "2020-01-01T00:00:00Z"}})
        container.name = "bot1"
        lookups = []

        def get(name):
            """Stop, status, status before the archive, removal: each looks the container up once."""
            lookups.append(name)
            if len(lookups) == fails_at + 1:
                raise DockerException("private detail")
            return container

        service = DockerService.__new__(DockerService)
        service.client = SimpleNamespace(containers=SimpleNamespace(get=get))

        await run_fsm(make_orchestrator(db, StubMQTT()), service, StubArchiver())

        assert container.remove.call_count == 1
        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert "missing_evidence" not in ev  # the failed call is the only reason
        assert [(failed["call"], failed["error"]) for failed in ev["failed_docker_calls"]] == [(call, "docker_error")]
        assert "private detail" not in run.retirement_evidence

    @pytest.mark.asyncio
    @pytest.mark.parametrize("restarted, silent_from, archived, removals, reason", [
        ("before_the_archive", None, [], [], "before the archive (status: running)"),
        ("after_the_archive", None, ["bot1"], [("bot1", False)], "before its removal (status: running)"),
        (None, 2, [], [], "before the archive (status: docker_error)"),
    ], ids=["before_the_archive", "after_the_archive", "not_known"])
    async def test_a_container_that_does_not_stay_stopped_is_kept(
            self, db, restarted, silent_from, archived, removals, reason):
        """Somebody started it with Docker itself after it was seen to exit. That exit says nothing about
        the bot that runs now: it was archived while it ran, killed by force, and called verified."""
        await seed_bot_run(db, run_status="RUNNING")
        mqtt, dockermgr = StubMQTT(), RestartableDocker(silent_from=silent_from)
        orch = make_orchestrator(db, mqtt)

        async def harvest(*args, **kwargs):
            if restarted == "before_the_archive":
                dockermgr.start_container("bot1")
            return []

        class Archiver(StubArchiver):
            def archive_locally(self, name, instance_dir, before_delete=None):
                super().archive_locally(name, instance_dir)
                if restarted == "after_the_archive":
                    dockermgr.start_container("bot1")

        orch._harvest_purses = harvest
        archiver = Archiver()

        await run_fsm(orch, dockermgr, archiver)

        assert (archiver.archived, dockermgr.remove_calls) == (archived, removals)  # and never by force
        run = await fetch_run(db)
        assert (run.run_status, run.stopped_at, run.error_message) == ("RUNNING", None, None)
        assert (run.deployment_status, run.retirement_status) == ("DEPLOYED", RETIREMENT_UNVERIFIED)
        ev = evidence_of(run)
        assert reason in ev["failure"]
        assert ev["container_kept"] is True
        assert "process_exited_at" not in ev and "state_flushed_at" not in ev
        assert ev["earlier_exit"]["process_exited_at"] is not None
        assert "bot1" in orch.active_bots
        assert mqtt.cleared == []
        assert orch.stopping_bots == set()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("shown", [137, None], ids=["killed", "not_known"])
    async def test_another_exit_code_before_the_archive_voids_the_clean_exit(self, db, shown):
        """Somebody started the container with Docker itself after its clean exit, and it has ended again.
        It is stopped, so it is archived, but the clean exit is not the last thing the bot did."""
        await seed_bot_run(db, run_status="RUNNING")
        dockermgr, archiver = StubDockerManager(exit_code=0), StubArchiver()
        orch = make_orchestrator(db, StubMQTT())

        async def harvest(*args, **kwargs):
            dockermgr.exit_code = shown
            return []

        orch._harvest_purses = harvest

        await run_fsm(orch, dockermgr, archiver)

        assert (archiver.archived, dockermgr.remove_calls) == (["bot1"], [("bot1", False)])
        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert ev["missing_evidence"] == ["state_flushed_at"]  # the exit code is the only reason
        assert "state_flush_basis" not in ev
        assert ev["container_exit_code"] == shown
        assert ev["earlier_exit"]["container_exit_code"] == 0
        assert ev["earlier_exit"]["state_flushed_at"] is not None
        assert "bot1" not in orch.active_bots  # it has exited

    @pytest.mark.asyncio
    async def test_a_final_commit_that_comes_late_leaves_the_run_unverified(self, db, monkeypatch):
        """The connection breaks while the database works on the first final write. The second write
        reads the run as it was before, and only then is the first one committed. A status that looks
        unchanged was left out of the second write, and VERIFIED stayed next to the failure."""
        run_id = await seed_bot_run(db, run_status="RUNNING")
        real_context, real_read = db.get_session_context, BotRunRepository.get_bot_run_by_id
        real_finalize = BotRunRepository.finalize_bot_run_retirement
        table = BotRun.__table__
        pending = []

        async def finalize(repo_self, *args, **kwargs):
            row = await real_finalize(repo_self, *args, **kwargs)
            if not pending:
                pending.append({column.name: getattr(row, column.name) for column in table.columns})
            return row

        @asynccontextmanager
        async def context():
            before = len(pending)
            async with real_context() as session:
                yield session
                if len(pending) > before:
                    raise ConnectionError("private detail")  # nobody sees this write yet

        async def read(repo_self, bot_run_id):
            run = await real_read(repo_self, bot_run_id)
            assert run.retirement_status == RETIREMENT_UNVERIFIED
            await repo_self.session.execute(update(table).where(table.c.id == bot_run_id).values(pending[0]))
            return run

        monkeypatch.setattr(BotRunRepository, "finalize_bot_run_retirement", finalize)
        monkeypatch.setattr(BotRunRepository, "get_bot_run_by_id", read)
        monkeypatch.setattr(db, "get_session_context", context)

        await run_fsm(make_orchestrator(db, StubMQTT()), StubDockerManager(), StubArchiver())

        assert (pending[0]["deployment_status"], pending[0]["retirement_status"]) == ("ARCHIVED", RETIREMENT_VERIFIED)
        run = await fetch_run(db)
        assert (run.id, run.run_status, run.deployment_status) == (run_id, "STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert [failed["error"] for failed in evidence_of(run)["failed_writes"]] == ["ConnectionError"]

    @pytest.mark.asyncio
    async def test_a_final_commit_without_an_answer_leaves_the_run_unverified(self, db, monkeypatch):
        """The database commits the final write, but the answer is lost. The run is then archived, and
        the second write has to find it all the same."""
        run_id = await seed_bot_run(db, run_status="RUNNING")
        real_context, real_finalize = db.get_session_context, BotRunRepository.finalize_bot_run_retirement
        finalized, committed = [], []

        async def finalize(repo_self, *args, **kwargs):
            finalized.append(kwargs)
            return await real_finalize(repo_self, *args, **kwargs)

        @asynccontextmanager
        async def context():
            before = len(finalized)
            async with real_context() as session:
                yield session
            if (before, len(finalized)) == (0, 1):
                run = await fetch_run(db)
                committed.append((run.deployment_status, run.retirement_status))
                raise ConnectionError("private detail")

        monkeypatch.setattr(BotRunRepository, "finalize_bot_run_retirement", finalize)
        monkeypatch.setattr(db, "get_session_context", context)

        await run_fsm(make_orchestrator(db, StubMQTT()), StubDockerManager(), StubArchiver())

        assert committed == [("ARCHIVED", RETIREMENT_VERIFIED)]
        assert len(finalized) == 2
        run = await fetch_run(db)
        assert (run.id, run.run_status, run.deployment_status) == (run_id, "STOPPED", "ARCHIVED")
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        ev = evidence_of(run)
        assert [failed["error"] for failed in ev["failed_writes"]] == ["ConnectionError"]
        assert "private detail" not in run.retirement_evidence

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failures, statuses", [
        (1, ("STOPPED", "ARCHIVED")),
        (2, ("RUNNING", "DEPLOYED")),
    ], ids=["second_attempt_succeeds", "both_fail"])
    async def test_the_final_statuses_are_written_together_or_not_at_all(self, db, monkeypatch, failures, statuses):
        """They were two transactions. A failure of one left a run that is archived and running, or
        one that is verified and still deployed."""
        await seed_bot_run(db, run_status="RUNNING")
        real_finalize = BotRunRepository.finalize_bot_run_retirement
        errors = [RuntimeError("injected crash") for _ in range(failures)]

        async def finalize(repo_self, *args, **kwargs):
            row = await real_finalize(repo_self, *args, **kwargs)
            if errors:
                raise errors.pop()
            return row

        monkeypatch.setattr(BotRunRepository, "finalize_bot_run_retirement", finalize)

        await run_fsm(make_orchestrator(db, StubMQTT()), StubDockerManager(), StubArchiver())

        assert errors == []
        run = await fetch_run(db)
        assert (run.run_status, run.deployment_status) == statuses
        assert run.retirement_status == RETIREMENT_UNVERIFIED
        assert (run.stopped_at is None) == (failures == 2)
        ev = evidence_of(run)
        assert ev["archived_at"] is not None  # the evidence so far
        assert len(ev.get("failed_writes", [])) == (1 if failures == 1 else 0)


# ===========================================================================
# While a retirement runs, it owns the bot (API-2.1)
# ===========================================================================

async def one_round_of_the_update_loop(orch):
    with patch("services.bots_orchestrator.asyncio.sleep", side_effect=asyncio.CancelledError):
        with pytest.raises(asyncio.CancelledError):
            await orch.update_active_bots()


@pytest.mark.usefixtures("bot1_folder")
class TestDuringARetirement:
    @pytest.mark.asyncio
    async def test_the_status_of_all_bots_shows_the_bot_until_it_has_exited(self, db):
        """What the owner looks at is the status route, and not the dictionary behind it."""
        await seed_bot_run(db)
        orch = make_orchestrator(db, StubMQTT())
        shown = []

        class WatchedDocker(StubDockerManager):
            def stop_container(self, name):
                shown.append(get_active_bots_status(bots_manager=orch)["data"])

        await run_fsm(orch, WatchedDocker(), StubArchiver())

        [data] = shown
        assert {name: (bot["status"], bot["source"]) for name, bot in data.items()} == {
            "bot1": ("stopping", "docker")}
        assert get_active_bots_status(bots_manager=orch)["data"] == {}

    def test_a_bot_that_disappears_while_the_status_is_collected_is_left_out(self, db):
        """The route runs in a thread, and a retirement removes its entry from the event loop. "bot1"
        goes while its own status is read, "bot2" before. Each made the whole answer fail."""
        class RemovingMQTT(StubMQTT):
            def get_bot_logs(self, bot_id):
                if bot_id == "bot1":
                    del orch.active_bots["bot1"], orch.active_bots["bot2"]
                return super().get_bot_logs(bot_id)

        orch = make_orchestrator(db, RemovingMQTT(), containers=["bot1", "bot2", "bot3"])

        data = get_active_bots_status(bots_manager=orch)["data"]

        assert {name: (bot["status"], bot["source"]) for name, bot in data.items()} == {
            "bot3": ("stopped", "docker")}

    @pytest.mark.asyncio
    async def test_a_failed_stop_keeps_a_running_bot_whose_image_lost_its_tag(self, db):
        """The broker is down: the stop cannot be sent, and no bot is heard on MQTT. Only Docker
        still knows the bot, and there only its mounts mark it."""
        await seed_bot_run(db, run_status="RUNNING")
        mqtt = StubMQTT(published=False)
        orch = make_orchestrator(db, mqtt, containers=[docker_container("bot1", image=None)])

        await run_fsm(orch, StubDockerManager(), StubArchiver())
        await one_round_of_the_update_loop(orch)

        assert "bot1" in orch.active_bots
        assert mqtt.cleared == []

    @pytest.mark.asyncio
    async def test_the_update_loop_leaves_the_bot_in_the_active_list(self, db):
        """The loop took every stopping bot off the list within a second, whatever the
        retirement then did with it."""
        mqtt = StubMQTT()
        orch = make_orchestrator(db, mqtt)
        orch.set_bot_stopping("bot1")

        await one_round_of_the_update_loop(orch)
        assert "bot1" in orch.active_bots
        assert mqtt.cleared == []
        assert orch.get_bot_status("bot1")["status"] == "stopping"

        # The retirement gave up and the container is gone: now the loop removes the bot.
        orch.clear_bot_stopping("bot1")
        orch.docker_client.by_key.clear()
        await one_round_of_the_update_loop(orch)
        assert "bot1" not in orch.active_bots
        assert mqtt.cleared == ["bot1"]

    @pytest.mark.asyncio
    async def test_no_command_reaches_the_bot(self, db):
        """A start would trade again after the bot has confirmed that it stopped."""
        mqtt = StubMQTT()
        mqtt.publish_command = AsyncMock(return_value=True)
        orch = make_orchestrator(db, mqtt)
        orch.set_bot_stopping("bot1")
        for command in (orch.start_bot("bot1", StubDockerManager()), orch.stop_bot("bot1"),
                        orch.import_strategy_for_bot("bot1", "s"), orch.configure_bot("bot1", {})):
            result = await command
            assert result["success"] is False
            assert "being stopped" in result["message"]
        mqtt.publish_command.assert_not_awaited()
        assert mqtt.commands == []  # a start waits for the answer of the bot, so it goes another way

        orch.clear_bot_stopping("bot1")
        assert (await orch.start_bot("bot1", StubDockerManager()))["success"] is True
        assert [command for _, command, _ in mqtt.commands] == ["start"]

    @pytest.mark.asyncio
    async def test_no_docker_route_brings_the_bot_back_or_takes_its_container(self, db):
        """The purse harvest waits after the bot was seen to exit, and its folder is still there. A
        start then let the retirement archive and kill a bot that runs; a removal or the cleanup took
        the container away before the archive had succeeded."""
        await seed_bot_run(db)
        dockermgr, archiver = RestartableDocker(), StubArchiver()
        orch = make_orchestrator(db, StubMQTT())
        app = FastAPI()
        app.include_router(docker_router)
        app.dependency_overrides = {
            get_bots_orchestrator: lambda: orch,
            get_docker_service: lambda: dockermgr,
            get_bot_archiver: lambda: archiver,
        }

        async def post(path):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.post(f"/docker/{path}")

        during = []

        async def harvest(*args, **kwargs):
            for path in ("start-container/bot1", "remove-container/bot1", "clean-exited-containers"):
                during.append(await post(path))
            return []

        orch._harvest_purses = harvest

        await run_fsm(orch, dockermgr, archiver)

        assert [answer.status_code for answer in during] == [409, 409, 409]
        assert all("bot1" in answer.json()["detail"] for answer in during)
        assert (archiver.archived, dockermgr.remove_calls) == (["bot1"], [("bot1", False)])
        assert (await fetch_run(db)).retirement_status == RETIREMENT_VERIFIED

        # Only the bot that is being retired is refused, and only as long as that takes.
        orch.set_bot_stopping("another")
        assert (await post("start-container/bot1")).status_code == 200
        orch.clear_bot_stopping("another")
        assert (await post("clean-exited-containers")).status_code == 200

    @pytest.mark.asyncio
    async def test_two_requests_retire_the_bot_once(self, db):
        """The second one would find the folder gone and turn a verified run into an error."""
        await seed_bot_run(db)
        mqtt, dockermgr, archiver = StubMQTT(), StubDockerManager(), StubArchiver()
        orch = make_orchestrator(db, mqtt)

        await asyncio.gather(*[run_fsm(orch, dockermgr, archiver) for _ in range(2)])

        assert [command for _, command, _ in mqtt.commands].count("stop") == 1
        assert archiver.archived == ["bot1"]
        assert (await fetch_run(db)).retirement_status == RETIREMENT_VERIFIED


# ===========================================================================
# CFH guard: STOPPED alone is no longer trusted — nor is the bare marker
# ===========================================================================

def make_source(tmp_path, name="SRC-20260712-230254"):
    inst = tmp_path / "instances" / name
    data = inst / "data"
    data.mkdir(parents=True, exist_ok=True)
    return ResolvedSource(instance_name=name, data_dir=data, instance_dir=inst, origin="instances")


def make_dest(tmp_path, name="NEW-20260713-000000"):
    data = tmp_path / "instances" / name / "data"
    data.mkdir(parents=True, exist_ok=True)
    return data


def make_docker_exited():
    client = MagicMock()
    container = MagicMock()
    container.status = "exited"
    client.containers.get.return_value = container
    return client


def make_repo(rows):
    repo = MagicMock()
    repo.get_bot_runs = AsyncMock(return_value=list(rows))
    return repo


def make_dep(accept_ungraceful=False):
    return SimpleNamespace(resume_accept_ungraceful=accept_ungraceful)


def verified_row(instance_name, **evidence_overrides):
    """A bot_runs row as the state machine would persist a VERIFIED
    retirement: marker AND full spec evidence."""
    ev = full_evidence()
    ev.update(evidence_overrides)
    return SimpleNamespace(
        instance_name=instance_name,
        run_status="STOPPED",
        stopped_at=datetime(2026, 7, 12, 23, 5, 0),
        retirement_status=RETIREMENT_VERIFIED,
        retirement_evidence=json.dumps(ev),
    )


class TestCFHRequiresVerifiedRetirement:
    @pytest.mark.asyncio
    async def test_legacy_stopped_row_refused(self, tmp_path):
        """A row predating the evidence schema (no retirement_status at all):
        STOPPED + stopped_at used to pass — it must now refuse (CDX-005)."""
        source = make_source(tmp_path)
        legacy = SimpleNamespace(
            instance_name=source.instance_name,
            run_status="STOPPED",
            stopped_at=datetime(2026, 7, 12, 23, 5, 0),
        )
        with pytest.raises(ResumeError) as exc:
            await run_guards(
                source, make_dest(tmp_path), make_dep(),
                make_docker_exited(), make_repo([legacy]),
            )
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "unverified" in exc.value.message.lower()

    @pytest.mark.asyncio
    async def test_unverified_retirement_refused(self, tmp_path):
        source = make_source(tmp_path)
        row = SimpleNamespace(
            instance_name=source.instance_name,
            run_status="STOPPED",
            stopped_at=datetime(2026, 7, 12, 23, 5, 0),
            retirement_status=RETIREMENT_UNVERIFIED,
        )
        with pytest.raises(ResumeError) as exc:
            await run_guards(
                source, make_dest(tmp_path), make_dep(),
                make_docker_exited(), make_repo([row]),
            )
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE

    @pytest.mark.asyncio
    async def test_verified_marker_without_evidence_refused(self, tmp_path):
        """CDX-R04: retirement_status is an unconstrained column — a bare
        VERIFIED marker with NO persisted evidence must refuse."""
        source = make_source(tmp_path)
        row = SimpleNamespace(
            instance_name=source.instance_name,
            run_status="STOPPED",
            stopped_at=datetime(2026, 7, 12, 23, 5, 0),
            retirement_status=RETIREMENT_VERIFIED,
            retirement_evidence=None,
        )
        with pytest.raises(ResumeError) as exc:
            await run_guards(
                source, make_dest(tmp_path), make_dep(),
                make_docker_exited(), make_repo([row]),
            )
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "marker alone" in exc.value.message.lower()

    @pytest.mark.asyncio
    async def test_verified_marker_with_malformed_evidence_refused(self, tmp_path):
        """CDX-R04: unparseable evidence never validates."""
        source = make_source(tmp_path)
        row = SimpleNamespace(
            instance_name=source.instance_name,
            run_status="STOPPED",
            stopped_at=datetime(2026, 7, 12, 23, 5, 0),
            retirement_status=RETIREMENT_VERIFIED,
            retirement_evidence="{not json",
        )
        with pytest.raises(ResumeError) as exc:
            await run_guards(
                source, make_dest(tmp_path), make_dep(),
                make_docker_exited(), make_repo([row]),
            )
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE

    @pytest.mark.asyncio
    async def test_verified_marker_with_incomplete_evidence_refused(self, tmp_path):
        """CDX-R04: a VERIFIED marker whose evidence is missing a spec
        postcondition (here: exchange-confirmed zero open orders) refuses."""
        source = make_source(tmp_path)
        row = verified_row(source.instance_name, zero_open_orders_confirmed_at=None)
        with pytest.raises(ResumeError) as exc:
            await run_guards(
                source, make_dest(tmp_path), make_dep(),
                make_docker_exited(), make_repo([row]),
            )
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "zero_open_orders_confirmed_at" in exc.value.message

    @pytest.mark.asyncio
    async def test_verified_retirement_passes(self, tmp_path):
        """The fully-evidenced row — marker AND complete spec evidence — is
        the ONLY row the guard passes without an override."""
        source = make_source(tmp_path)
        row = verified_row(source.instance_name)
        report = await run_guards(
            source, make_dest(tmp_path), make_dep(),
            make_docker_exited(), make_repo([row]),
        )
        assert report.passed
        check = next(c for c in report.checks if c.name == "graceful_source")
        assert check.passed and not report.warnings

    @pytest.mark.asyncio
    async def test_human_override_still_works_with_loud_warning(self, tmp_path):
        """The pre-existing explicit override extends to the retirement
        refusal — default refuse, opt-in accept, loudly recorded."""
        source = make_source(tmp_path)
        legacy = SimpleNamespace(
            instance_name=source.instance_name,
            run_status="STOPPED",
            stopped_at=datetime(2026, 7, 12, 23, 5, 0),
        )
        report = await run_guards(
            source, make_dest(tmp_path), make_dep(accept_ungraceful=True),
            make_docker_exited(), make_repo([legacy]),
        )
        assert report.passed
        assert any("UNGRACEFUL SOURCE ACCEPTED" in w for w in report.warnings)


# ===========================================================================
# MQTT: publication vs acknowledgement; reply-topic correlation
# ===========================================================================

class TestPublishCommandWithAck:
    def _manager(self, connected=True, publish_side_effect=None):
        m = MQTTManager(host="localhost", port=1883, username="u", password="p")
        m._connected = connected
        client = MagicMock()
        client.publish = AsyncMock(side_effect=publish_side_effect)
        m._client = client if connected else None
        return m

    @pytest.mark.asyncio
    async def test_not_connected_reports_unpublished(self):
        m = self._manager(connected=False)
        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=0.01)
        assert result == {"published": False, "response": None}

    @pytest.mark.asyncio
    async def test_publish_error_reports_unpublished(self):
        m = self._manager(publish_side_effect=Exception("broker down"))
        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=0.01)
        assert result == {"published": False, "response": None}
        assert m._pending_responses == {}

    @pytest.mark.asyncio
    async def test_published_without_ack_is_not_an_ack(self):
        """The broker accepted the publish but the bot never answered: the
        result must say so explicitly — this is the CDX-005 distinction."""
        m = self._manager()
        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=0.01)
        assert result["published"] is True
        assert result["response"] is None
        assert m._pending_responses == {}  # future cleaned up

    @pytest.mark.asyncio
    async def test_bot_response_returned(self):
        m = self._manager()

        async def answer():
            for _ in range(100):
                if m._pending_responses:
                    topic = next(iter(m._pending_responses))
                    m._pending_responses[topic].set_result({"status": 200})
                    return
                await asyncio.sleep(0.005)

        task = asyncio.ensure_future(answer())
        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=2.0)
        await task
        assert result == {"published": True, "response": {"status": 200}}

    @pytest.mark.asyncio
    async def test_same_millisecond_reply_topics_do_not_collide(self):
        """CDX-R05: two concurrent commands started in the SAME millisecond
        must get distinct reply topics, and each pending future must receive
        its OWN response — no overwrite, no cross-attribution."""
        m = self._manager()
        with patch("utils.mqtt_manager.time") as frozen:
            frozen.time.return_value = 1_752_624_000.0  # both calls: same ms
            t1 = asyncio.ensure_future(m.publish_command_with_ack("bot1", "stop", {}, timeout=2.0))
            t2 = asyncio.ensure_future(m.publish_command_with_ack("bot2", "stop", {}, timeout=2.0))
            for _ in range(200):
                if len(m._pending_responses) == 2:
                    break
                await asyncio.sleep(0.005)
            topics = list(m._pending_responses.keys())
            assert len(topics) == 2 and topics[0] != topics[1]
            m._pending_responses[topics[0]].set_result({"data": {"who": "first"}})
            m._pending_responses[topics[1]].set_result({"data": {"who": "second"}})
            r1 = await t1
            r2 = await t2
        assert r1["response"]["data"]["who"] == "first"
        assert r2["response"]["data"]["who"] == "second"

    @pytest.mark.asyncio
    async def test_on_published_runs_after_publish_before_ack(self):
        """CDX-R06: the on_published boundary callback fires once the broker
        accepts the publish, BEFORE the acknowledgement arrives."""
        m = self._manager()
        order = []

        async def cb():
            order.append("published")

        async def answer():
            for _ in range(200):
                if m._pending_responses:
                    order.append("answered")
                    topic = next(iter(m._pending_responses))
                    m._pending_responses[topic].set_result(rpc_reply(200))
                    return
                await asyncio.sleep(0.005)

        task = asyncio.ensure_future(answer())
        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=2.0, on_published=cb)
        await task
        assert result["published"] is True and result["response"] is not None
        assert order == ["published", "answered"]

    @pytest.mark.asyncio
    async def test_on_published_not_called_when_publish_fails(self):
        m = self._manager(publish_side_effect=Exception("broker down"))
        called = []

        async def cb():
            called.append(True)

        result = await m.publish_command_with_ack("bot1", "stop", {}, timeout=0.01, on_published=cb)
        assert result == {"published": False, "response": None}
        assert called == []


# ===========================================================================
# DockerService: exit codes must be observable
# ===========================================================================

class TestContainerExitCode:
    def _service(self, exit_code):
        service = DockerService.__new__(DockerService)
        container = MagicMock()
        container.status = "exited"
        container.attrs = {"State": {"ExitCode": exit_code, "StartedAt": "2026-07-16T12:00:00.123456789Z"}}
        service.client = MagicMock()
        service.client.containers.get.return_value = container
        return service

    def test_exit_code_extracted(self):
        """attrs["State"] is a dict; the old getattr() on it ALWAYS returned
        None, which would make state-flush evidence impossible to confirm."""
        status = self._service(0).get_container_status("bot1")
        assert status["state"]["exit_code"] == 0

    def test_nonzero_exit_code_extracted(self):
        status = self._service(137).get_container_status("bot1")
        assert status["state"]["exit_code"] == 137

    def test_the_last_start_is_extracted(self):
        """It tells the process that ended from the one that reported its stop (API-3.2)."""
        status = self._service(0).get_container_status("bot1")
        assert status["state"]["started_at"] == "2026-07-16T12:00:00.123456789Z"
