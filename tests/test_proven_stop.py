"""A stop is only verified when it is proven (API-3.2).

Three things are proven here, each through the real state machine with the stand-ins of test_retirement_fsm for the bot, the
exchange and Docker: that the stop of this very run is complete and clean, that the exchange shows no open order of the bot,
and that the archive holds what the instance folder held before the container and the folder go.
"""
import asyncio
import hashlib
import io
import json
import os
import shutil
import tarfile
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from docker.errors import DockerException
from fastapi import HTTPException
from requests.exceptions import ReadTimeout

from database.repositories.bot_run_repository import RETIREMENT_UNVERIFIED, RETIREMENT_VERIFIED, BotRunRepository
from models import StopBotAction
from routers.archived_bots import delete_archived_bot, get_database_status
from routers.bot_orchestration import stop_bot
from routers.controllers import update_bot_controller_config
from routers.docker import clean_exited_containers, remove_container
from services import bots_orchestrator
from services.docker_service import DockerService
from services.resume_service import _enumerate_candidate_instances
from test_retirement_fsm import (  # noqa: F401
    FAST,
    RPC_NO_STRATEGY,
    RPC_STOP_COMPLETE,
    RPC_STRATEGY_RUNNING,
    RestartableDocker,
    StubArchiver,
    StubDockerManager,
    StubExchange,
    StubMQTT,
    booking,
    bot1_folder,
    bots_dir,
    db,
    evidence_of,
    fetch_run,
    host_bots_path,
    make_orchestrator,
    open_order,
    run_fsm,
    seed_bot_run,
    with_record,
)
from utils import bot_archiver
from utils.bot_archiver import ArchiveError, BotArchiver
from utils.file_system import fs_util

pytestmark = pytest.mark.usefixtures("bot1_folder")

# One entry of the lists of orders in the engine's stop record. Only their number is kept.
ORDER = {"connector": "private detail", "order_id": "HBOT-1"}

# What "bot1" was deployed with, and what its folder has.
MARKET = ("nonkyc", "XMR-USDT")


async def retire(db, mqtt=None, dockermgr=None, archiver=None, orch=None, markets=(MARKET,), **kwargs):  # noqa: F811
    """Retire "bot1". Returns its run and the evidence. Whatever is not given works and is clean."""
    await seed_bot_run(db, markets=markets)
    orch = orch or make_orchestrator(db, mqtt or StubMQTT())
    await run_fsm(orch, dockermgr or StubDockerManager(), archiver or StubArchiver(), **kwargs)
    run = await fetch_run(db)
    return run, evidence_of(run)


# ===========================================================================
# The engine's record of the stop
# ===========================================================================

@pytest.mark.parametrize("reply", [
    RPC_NO_STRATEGY,
    {**RPC_NO_STRATEGY, "data": {**RPC_NO_STRATEGY["data"], "stop_complete": None}},
], ids=["no_field", "empty_field"])
async def test_a_bot_of_the_old_build_is_retired_but_not_verified(db, reply):  # noqa: F811
    """It only says that no strategy runs. That ends the wait and the retirement goes on as before, to its end."""
    dockermgr = StubDockerManager()

    run, ev = await retire(db, StubMQTT(status_response=reply), dockermgr)

    assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
    assert dockermgr.remove_calls == [("bot1", False)]
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["strategy_stopped_at"] is not None
    assert "sends no record of a completed stop" in ev["quiescence_basis"]
    assert ev["zero_open_orders_confirmed_at"] is not None  # the exchange was asked all the same
    assert ev["missing_evidence"] == ["quiescence_confirmed_at", "state_flushed_at"]  # the only reason


@pytest.mark.parametrize("before, after", [
    # The engine drops its record at the next start. If one is still there, it is of the stop before that.
    (with_record(RPC_STRATEGY_RUNNING), RPC_STOP_COMPLETE),
    # The run had stopped, or was stopping, before the request, and the record now names another one.
    (with_record(RPC_NO_STRATEGY, bot_run_id="run-2"), RPC_STOP_COMPLETE),
    (with_record(RPC_STRATEGY_RUNNING, stop_complete=False, bot_run_id="run-2"), RPC_STOP_COMPLETE),
    # Nothing tells which run the record is of.
    (None, RPC_STOP_COMPLETE),
    (RPC_STRATEGY_RUNNING, with_record(RPC_NO_STRATEGY, bot_run_id=None)),
], ids=["record_of_an_earlier_stop", "other_run_id", "other_run_id_while_stopping", "silent_before", "no_run_id"])
async def test_a_complete_stop_of_another_run_proves_nothing(db, before, after):  # noqa: F811
    run, ev = await retire(db, StubMQTT(before=before, status_response=after))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "not known to be the one of this run" in ev["quiescence_basis"]
    assert ev["stop_record"]["stop_complete"] is True
    assert ev["missing_evidence"] == ["quiescence_confirmed_at", "state_flushed_at"]


@pytest.mark.parametrize("before, after", [
    (with_record(RPC_STRATEGY_RUNNING, bot_run_id="run-0"), RPC_STOP_COMPLETE),
    # POST /stop-bot came first: the stop is under way, or complete.
    (with_record(RPC_STRATEGY_RUNNING, stop_complete=False), RPC_STOP_COMPLETE),
    (RPC_STOP_COMPLETE, RPC_STOP_COMPLETE),
], ids=["after_an_earlier_run", "stopping_already", "stopped_already"])
async def test_the_record_of_this_run_verifies_it(db, before, after):  # noqa: F811
    run, ev = await retire(db, StubMQTT(before=before, status_response=after))

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["stop_record"]["bot_run_id"] == "run-1"


class StepwiseMQTT(StubMQTT):
    """After the stop, one status reply after the other. The last one stays."""

    def __init__(self, *replies):
        super().__init__()
        self.replies = list(replies)

    async def publish_command_with_ack(self, bot_id, command, *args, **kwargs):
        if self.replies and any(sent == "stop" for _, sent, _ in self.commands):
            self.status_response = self.replies.pop(0)
        return await super().publish_command_with_ack(bot_id, command, *args, **kwargs)


async def test_the_retirement_waits_for_the_end_of_the_shutdown(db):  # noqa: F811
    """The strategy is gone at once. Then the engine still cancels orders and writes its records."""
    shutting_down = with_record(RPC_NO_STRATEGY, stop_complete=False, in_flight_orders=[ORDER, ORDER])
    mqtt = StepwiseMQTT(RPC_STRATEGY_RUNNING, shutting_down, shutting_down, RPC_STOP_COMPLETE)

    run, ev = await retire(db, mqtt, timeouts=replace(FAST, quiescence_timeout=10))

    assert [command for _, command, _ in mqtt.commands] == ["status", "stop"] + ["status"] * 4
    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["strategy_stopped_at"] <= ev["quiescence_confirmed_at"]
    assert ev["stop_record"]["in_flight_orders"] == 0  # what the last record says


async def test_a_run_that_begins_during_the_shutdown_does_not_complete_it(db):  # noqa: F811
    """Before the stop there is no record, as always. The first one after it names the run that was told to stop."""
    mqtt = StepwiseMQTT(with_record(RPC_NO_STRATEGY, stop_complete=False), RPC_STRATEGY_RUNNING,
                        with_record(RPC_NO_STRATEGY, bot_run_id="run-2"))

    run, ev = await retire(db, mqtt)

    assert mqtt.replies == []  # the complete stop of the other run was seen
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "not known to be the one of this run" in ev["quiescence_basis"]
    assert (ev["stop_record"]["bot_run_id"], ev["stop_record"]["stop_complete"]) == ("run-1", False)
    assert ev["missing_evidence"] == ["quiescence_confirmed_at", "state_flushed_at"]


@pytest.mark.parametrize("when", ["before_the_exit", "before_the_archive", "not_known"])
async def test_the_clean_exit_of_another_process_does_not_end_the_stop(db, when):  # noqa: F811
    """Docker started the container again after the bot had reported its stop. The new process ends with code 0 as well."""
    dockermgr, orch = StubDockerManager(), make_orchestrator(db, StubMQTT())

    def start_again():
        dockermgr.started_at = datetime.now(timezone.utc).isoformat()

    if when == "before_the_exit":
        dockermgr.stop_container = lambda name: start_again()
    elif when == "before_the_archive":
        async def harvest(*args, **kwargs):
            start_again()
            return []

        orch._harvest_purses = harvest
    else:
        dockermgr.started_at = None

    run, ev = await retire(db, dockermgr=dockermgr, orch=orch)

    assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["container_exit_code"] == 0
    assert ev["container_started_at"] == dockermgr.started_at
    assert ev["missing_evidence"] == ["state_flushed_at"]  # the other process is the only reason
    assert ("earlier_exit" in ev) == (when == "before_the_archive")


class ApiEndsHere(StubDockerManager):
    """The API is ended when the retirement has got as far as the container."""

    def stop_container(self, name):
        raise asyncio.CancelledError()


@pytest.mark.parametrize("attempts, before, verdict", [
    ([True, False], RPC_STOP_COMPLETE, RETIREMENT_UNVERIFIED),
    ([True, False, False], RPC_STOP_COMPLETE, RETIREMENT_UNVERIFIED),
    ([False, False], RPC_STOP_COMPLETE, RETIREMENT_VERIFIED),
    # The bot trades again and no stop has begun, so this stop does cancel the orders.
    ([True, False], RPC_STRATEGY_RUNNING, RETIREMENT_VERIFIED),
], ids=["skipped", "skipped_two_attempts_ago", "never_skipped", "another_run_of_the_bot"])
async def test_a_retry_does_not_make_up_for_a_skipped_cancellation(db, attempts, before, verdict):  # noqa: F811
    """The engine answers with the record of the stop that is complete already. That one left the orders open."""
    await seed_bot_run(db)
    mqtt = StubMQTT()  # the bot trades before the first attempt, and answers with ``before`` from then on
    for skip in attempts[:-1]:
        with pytest.raises(asyncio.CancelledError):
            await run_fsm(make_orchestrator(db, mqtt), ApiEndsHere(), StubArchiver(), skip_order_cancellation=skip)
        mqtt = StubMQTT(before=before)

    await run_fsm(make_orchestrator(db, mqtt), StubDockerManager(), StubArchiver(), skip_order_cancellation=attempts[-1])

    run = await fetch_run(db)
    ev = evidence_of(run)
    assert run.retirement_status == verdict
    assert ("earlier_skip_order_cancellation" in ev) == (verdict == RETIREMENT_UNVERIFIED)
    assert "missing_evidence" not in ev  # the earlier attempt is the only reason


@pytest.mark.parametrize("before", [RPC_STOP_COMPLETE, RPC_STRATEGY_RUNNING], ids=["stopped", "not_yet_stopped"])
@pytest.mark.parametrize("skip, then", [(True, None), (True, "the_api_restarts"), (True, "the_write_fails"), (False, None)])
async def test_a_plain_stop_that_leaves_the_orders_open_is_remembered(db, monkeypatch, skip, then, before):  # noqa: F811
    """POST /stop-bot came first. The stop record does not say that the bot was told to leave its orders, and the
    retirement asks for the cancellation when nobody cancels any more."""
    await seed_bot_run(db)
    known_before_the_command = []

    async def publish(bot_name, command, data):
        assert (bot_name, command, data["skip_order_cancellation"]) == ("bot1", "stop", skip)
        known_before_the_command.append("earlier_skip_order_cancellation" in evidence_of(await fetch_run(db)))
        return True

    mqtt = StubMQTT(before=before)
    mqtt.publish_command = publish
    orch = make_orchestrator(db, mqtt)
    if then == "the_write_fails":
        monkeypatch.setattr(
            BotRunRepository, "note_skipped_cancellation", AsyncMock(side_effect=RuntimeError("private detail")))

    answer = await stop_bot(StopBotAction(bot_name="bot1", skip_order_cancellation=skip), orch)
    if then == "the_api_restarts":
        orch = make_orchestrator(db, mqtt)
    await run_fsm(orch, StubDockerManager(), StubArchiver())

    assert answer["response"] == {"success": True}  # a write that fails does not hold the stop back
    assert known_before_the_command == [skip and then != "the_write_fails"]
    run = await fetch_run(db)
    ev = evidence_of(run)
    assert run.retirement_status == (RETIREMENT_UNVERIFIED if skip else RETIREMENT_VERIFIED)
    assert ("earlier_skip_order_cancellation" in ev) == skip
    assert ev["skip_order_cancellation"] is False
    assert "missing_evidence" not in ev  # the plain stop is the only reason


async def test_a_shutdown_that_does_not_end_is_not_verified(db):  # noqa: F811
    run, ev = await retire(db, StubMQTT(status_response=with_record(RPC_NO_STRATEGY, stop_complete=False)))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["quiescence_basis"] == "timeout"
    assert ev["missing_evidence"] == ["quiescence_confirmed_at", "state_flushed_at"]


FAILED_BOOKING = {
    # A failed booking is one of the errors as well.
    "errors": ["booking: private detail"],
    "bookings": {"ladder-a": booking(), "ladder-b": booking("failed", reason="private detail")},
}


async def test_a_failed_booking_that_holds_the_stop_back_is_named(db):  # noqa: F811
    """The stop does not get complete then. The evidence says more than that the time was up."""
    stuck = with_record(RPC_NO_STRATEGY, stop_complete=False, **FAILED_BOOKING)

    run, ev = await retire(db, StubMQTT(status_response=stuck))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["quiescence_basis"] == "timeout"
    assert ev["stop_problems"] == ["errors: 1", "the last booking of controller 'ladder-b' failed"]
    assert "private detail" not in run.retirement_evidence


async def test_controllers_without_books_have_nothing_to_book(db):  # noqa: F811
    reply = with_record(RPC_NO_STRATEGY, bookings={"ladder": booking(), "other": booking("nothing_to_book")})

    run, ev = await retire(db, StubMQTT(status_response=reply))

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert "stop_problems" not in ev


@pytest.mark.parametrize("changes, problems", [
    ({"cancel_failures": [{**ORDER, "reason": "failed"}, {**ORDER, "reason": "not confirmed"}]}, ["cancel_failures: 2"]),
    ({"in_flight_orders": [ORDER]}, ["in_flight_orders: 1"]),
    ({"errors": ["recorder: private detail"]}, ["errors: 1"]),
    (FAILED_BOOKING, ["errors: 1", "the last booking of controller 'ladder-b' failed"]),
    ({"bookings": {"ladder-b": booking(unresolved_orders=[ORDER])}},
     ["the last booking of controller 'ladder-b': unresolved_orders: 1"]),
    ({"bookings": {"ladder-b": booking("private detail")}}, ["the last booking of controller 'ladder-b': result not known"]),
    ({"bookings": {"ladder-b": {"result": "booked"}}},
     ["the last booking of controller 'ladder-b': unresolved_orders: not known"]),
    ({"bookings": {"ladder-b": True}}, ["the last booking of controller 'ladder-b': not known"]),
    ({"cancel_failures": None}, ["cancel_failures: not known"]),
    ({"in_flight_orders": 0}, ["in_flight_orders: not known"]),
    ({"errors": None}, ["errors: not known"]),
    ({"bookings": None}, ["bookings: not known"]),
], ids=["cancellations_failed", "order_in_flight", "error", "booking_failed", "booking_left_an_order_open", "booking_unknown",
        "booking_without_orders", "booking_unreadable", "no_cancel_failures", "unreadable_in_flight_orders", "no_errors",
        "no_bookings"])
async def test_a_stop_that_is_complete_but_not_clean_is_not_verified(db, changes, problems):  # noqa: F811
    run, ev = await retire(db, StubMQTT(status_response=with_record(RPC_NO_STRATEGY, **changes)))

    assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["stop_problems"] == problems
    assert "missing_evidence" not in ev  # the problems are the only reason
    for name in ("cancel_failures", "in_flight_orders"):
        listed = changes.get(name, [])
        assert ev["stop_record"][name] == (len(listed) if isinstance(listed, list) else None)
    assert "private detail" not in run.retirement_evidence


# ===========================================================================
# The open orders, as the exchange shows them
# ===========================================================================

def add_controller(bots_dir, text):  # noqa: F811
    (bots_dir / "instances" / "bot1" / "conf" / "controllers" / "second.yml").write_text(text)


async def test_only_the_orders_of_a_bot_count(db):  # noqa: F811
    """The owner can have orders of their own on the pair. One of a bot on another pair is not of this bot."""
    exchange = StubExchange([
        open_order(None, "1"), open_order("by-hand", "2"), open_order("HBOT-1", "3", symbol="BTC/USDT")])

    run, _ = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_VERIFIED


@pytest.mark.parametrize("market", [
    {"symbol": "XMR_USDT"}, {"symbol": "xmr-usdt"}, {"symbol": None, "market": {"symbol": "XMR/USDT"}},
    {"symbol": None, "market": {"id": "64"}}, {"symbol": None},
], ids=["other_separator", "lower_case", "in_the_market", "no_symbol", "no_market"])
async def test_an_order_whose_market_is_written_otherwise_counts(db, market):  # noqa: F811
    """Only an order that clearly names another pair is left out. One that is left out by mistake would be a false zero."""
    exchange = StubExchange([{**open_order("HBOT-1"), **market}])
    exchange.ignores_market = True

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1


async def test_the_orders_of_other_bots_on_the_account_do_not_count(db):  # noqa: F811
    """Several ladders run on one account. The exchange takes no notice of ``symbol``, so asking with it gave the orders of
    all of them, and no stop could be verified while another bot was running."""
    exchange = StubExchange([open_order("HBOT-dash", "1", symbol="DASH/USDT"), open_order("HBOT-sal", "2", symbol="SAL/USDT")])

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["zero_open_orders_basis"] == "the exchange shows no open order of the bot"


async def test_an_order_behind_five_hundred_others_is_found(db):  # noqa: F811
    exchange = StubExchange([open_order(None, str(n)) for n in range(500)] + [open_order("HBOT-1", "500")])

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1


CLOSED_ORDERS = [open_order(f"HBOT-{n}", str(n), status="Filled") for n in range(500)]


async def test_an_order_behind_a_long_history_is_found(db):  # noqa: F811
    """The exchange does not call it active, and a whole page of closed orders comes before it."""
    exchange = StubExchange(
        CLOSED_ORDERS + [open_order("HBOT-open", "500", status="Partly Filled")], active_states=("Active",))

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1


async def test_a_long_history_without_an_open_order_is_verified(db):  # noqa: F811
    run, _ = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=StubExchange(CLOSED_ORDERS)))

    assert run.retirement_status == RETIREMENT_VERIFIED


@pytest.mark.parametrize("active_states", [("New", "Active", "Partly Filled"), ("Active",), ()],
                         ids=["all_that_can_trade", "literally_active", "none"])
async def test_every_order_that_can_still_trade_counts(db, active_states):  # noqa: F811
    """Whatever the exchange takes for "active". A state that is not known here counts as well."""
    states = ["New", "Active", "Partly Filled", "Something New", "Filled", "Cancelled", "Expired", "Rejected"]
    exchange = StubExchange(
        [open_order(f"HBOT-{state}", state, status=state) for state in states], active_states=active_states)

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 4


async def test_orders_that_are_closed_do_not_count(db):  # noqa: F811
    states = ["Filled", "Cancelled", "Canceled", "Expired", "Rejected"]
    exchange = StubExchange([open_order(f"HBOT-{state}", state, status=state) for state in states])

    run, _ = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_VERIFIED


@pytest.mark.parametrize("client_ids, remaining", [(["OTHER-1", "OTHER-2", "HBOT-1"], 2), (["HBOT-1"], 0)])
async def test_the_connector_says_which_orders_are_of_a_bot(db, client_ids, remaining):  # noqa: F811
    exchange = StubExchange([open_order(client_id, client_id) for client_id in client_ids])
    exchange.client_order_id_prefix = "OTHER"

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == (RETIREMENT_UNVERIFIED if remaining else RETIREMENT_VERIFIED)
    assert ev.get("open_orders_remaining", 0) == remaining


async def test_every_pair_of_the_controllers_is_asked_for(db, bots_dir):  # noqa: F811
    add_controller(bots_dir, yaml.safe_dump({"connector_name": "nonkyc", "trading_pair": "BTC-USDT"}))
    exchange = StubExchange([open_order("HBOT-1", symbol="BTC/USDT")])

    run, ev = await retire(
        db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange), markets=[("nonkyc", "BTC-USDT"), MARKET])

    assert set(exchange.asked) == {"BTC/USDT", "XMR/USDT"}
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1


async def test_a_pair_that_was_edited_after_the_deployment_does_not_hide_the_old_one(db):  # noqa: F811
    """The route changes the file of a bot that runs, and the bot goes on where it was. The exchange was then asked
    about the new pair only, which has no order."""
    exchange = StubExchange([open_order("HBOT-1")])

    await update_bot_controller_config("bot1", "ladder", {"trading_pair": "BTC-USDT"})
    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "other markets than those that the bot was deployed with" in ev["zero_open_orders_basis"]
    assert ev["controller_markets"] == [["nonkyc", "XMR-USDT"]]
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]


async def test_a_run_that_does_not_say_its_markets_is_not_verified(db):  # noqa: F811
    """It is from before the API kept them. Nobody knows whether its files were edited."""
    run, ev = await retire(db, markets=None)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "does not say which markets" in ev["zero_open_orders_basis"]
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]


@pytest.mark.parametrize("second_controller, kept, verdict", [
    ("connector_name: nonkyc\ntrading_pair: BTC-USDT\n",
     {"controller_markets": [["nonkyc", "BTC-USDT"], ["nonkyc", "XMR-USDT"]]}, RETIREMENT_VERIFIED),
    ("connector_name: [\n", {}, RETIREMENT_UNVERIFIED),
], ids=["readable", "broken"])
async def test_a_deployment_writes_down_the_markets_of_its_controllers(
        db, bots_dir, second_controller, kept, verdict):  # noqa: F811
    """A bot whose files do not tell them has its run all the same."""
    add_controller(bots_dir, second_controller)
    orch = make_orchestrator(db, StubMQTT())

    await orch.create_bot_run(
        bot_name="bot1", instance_name="bot1", strategy_type="controller", strategy_name="v2_with_controllers",
        account_name="acct", deployment_config={"image": "own/image:1"})
    created = await fetch_run(db)
    await run_fsm(orch, StubDockerManager(), StubArchiver())

    assert json.loads(created.deployment_config) == {"image": "own/image:1", **kept}
    assert (await fetch_run(db)).retirement_status == verdict


async def test_a_deployment_whose_folder_cannot_be_read_keeps_its_run(db, monkeypatch):  # noqa: F811
    """The bot runs by then. Without the row nothing would remember it."""
    orch = make_orchestrator(db, StubMQTT())
    monkeypatch.setattr(os, "listdir", MagicMock(side_effect=PermissionError("no access")))

    await orch.create_bot_run(
        bot_name="bot1", instance_name="bot1", strategy_type="controller", strategy_name="v2_with_controllers",
        account_name="acct", deployment_config={"image": "own/image:1"})

    created = await fetch_run(db)
    assert created is not None
    assert json.loads(created.deployment_config) == {"image": "own/image:1"}


async def test_an_order_that_turns_up_during_the_drain_is_not_verified(db):  # noqa: F811
    class Exchange(StubExchange):
        async def exchange_symbol_associated_to_pair(self, trading_pair):
            if self.asked:  # once already, before the drain
                self.open_orders = [open_order("HBOT-late")]
            return await super().exchange_symbol_associated_to_pair(trading_pair)

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=Exchange()))

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["orders_active_after_drain"] == 1
    assert ev["missing_evidence"] == ["fills_drained_at"]


class SilentExchange(StubExchange):
    async def _api_get(self, *args, **kwargs):
        await asyncio.Event().wait()


class SilentAboutOldOrdersExchange(StubExchange):
    async def _api_get(self, path_url, params, is_auth_required):
        if params["status"] == "all":
            await asyncio.Event().wait()
        return await super()._api_get(path_url, params, is_auth_required)


class WordyExchange(StubExchange):
    async def _api_get(self, *args, **kwargs):
        return {"error": "private detail"}


class RepeatsActiveOrdersExchange(StubExchange):
    """Only the answer about the active orders has every order twice. The one about the newest orders is in order."""

    async def _api_get(self, path_url, params, is_auth_required):
        orders = await super()._api_get(path_url, params, is_auth_required)
        return orders * 2 if params["status"] == "active" else orders


@pytest.mark.parametrize("exchange, error", [
    (SilentExchange(), "TimeoutError"),
    (SilentAboutOldOrdersExchange(CLOSED_ORDERS), "TimeoutError"),
    (StubExchange(error=ConnectionError("private detail")), "ConnectionError"),
    (WordyExchange(), "ValueError"),
    (StubExchange([open_order(None, str(n)) for n in range(3000)]), "ValueError"),  # there can be more than one answer has
    (StubExchange([open_order(None, str(n)) for n in range(2999)] + [open_order(None, "0")]), "ValueError"),  # as full
    (StubExchange([open_order(None, "1"), open_order(None, "1")]), "ValueError"),  # in the place of another one?
    # Only among the newest ones, and not word for word (see test_only_a_finished_order_may_be_listed_twice)
    (StubExchange([open_order(None, "1", status="Filled"), open_order(None, "1", status="Cancelled")]), "ValueError"),
    (RepeatsActiveOrdersExchange([open_order(None, "1")]), "ValueError"),  # only among the active ones
    (StubExchange([{"id": "1", "status": "Active"}]), "KeyError"),  # whose order is this?
], ids=["silent", "silent_about_old_orders", "refused", "no_list", "full_answer", "full_answer_with_an_id_twice",
        "an_id_twice", "an_id_twice_among_the_newest", "an_id_twice_among_the_active", "no_client_id"])
async def test_an_exchange_without_an_answer_is_not_an_empty_one(db, monkeypatch, exchange, error):  # noqa: F811
    monkeypatch.setattr(bots_orchestrator, "_EXCHANGE_ANSWER_TIMEOUT", 0.02)

    run, ev = await retire(db, orch=make_orchestrator(db, StubMQTT(), exchange=exchange))

    assert (run.run_status, run.deployment_status) == ("STOPPED", "ARCHIVED")
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"] == "no answer from the exchange"
    assert ev["open_orders_remaining"] is None
    assert {failed["error"] for failed in ev["failed_reads"]} == {error}
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]
    assert "private detail" not in run.retirement_evidence


class LateConnectors:
    """An API that could not load its connector when it started. ``load`` is what happens when it is asked for."""

    def __init__(self, load, credentials=("nonkyc",)):
        self.load, self.credentials, self.loaded, self.asked = load, list(credentials), {}, []

    def get_account_connectors(self, account_name):
        return self.loaded

    def list_available_credentials(self, account_name):
        return self.credentials if account_name == "acct" else []

    async def get_trading_connector(self, account_name, connector_name):
        self.asked.append((account_name, connector_name))
        self.loaded[connector_name] = await self.load()
        return self.loaded[connector_name]


async def test_a_connector_that_was_not_there_when_the_api_started_is_loaded(db):  # noqa: F811
    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = LateConnectors(AsyncMock(side_effect=StubExchange))

    run, ev = await retire(db, orch=orch)

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["zero_open_orders_basis"] == "the exchange shows no open order of the bot"
    assert orch.connector_service.asked == [("acct", "nonkyc")]


async def test_a_connector_that_is_loaded_late_still_finds_an_open_order(db):  # noqa: F811
    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = LateConnectors(AsyncMock(side_effect=lambda: StubExchange([open_order("HBOT-1")])))

    run, ev = await retire(db, orch=orch)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1


async def test_a_connector_that_cannot_be_loaded_proves_nothing(db):  # noqa: F811
    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = LateConnectors(AsyncMock(side_effect=OSError("private detail")))

    run, ev = await retire(db, orch=orch)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"] == "no answer from the exchange"
    assert {failed["error"] for failed in ev["failed_reads"]} == {"OSError"}
    assert "private detail" not in run.retirement_evidence


async def test_a_connector_without_credentials_is_not_loaded(db):  # noqa: F811
    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = LateConnectors(AsyncMock(side_effect=StubExchange), credentials=())

    run, ev = await retire(db, orch=orch)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "no connector 'nonkyc' for the account 'acct'" in ev["zero_open_orders_basis"]
    assert orch.connector_service.asked == []


async def test_a_connector_that_loads_slowly_is_not_left_half_loaded(db, monkeypatch):  # noqa: F811
    """The question gives up after its time. The loading goes on, and the connector is there afterwards."""
    monkeypatch.setattr(bots_orchestrator, "_EXCHANGE_ANSWER_TIMEOUT", 0.01)
    go_on = asyncio.Event()

    async def load():
        await go_on.wait()
        return StubExchange()

    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = LateConnectors(load)

    run, ev = await retire(db, orch=orch)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"] == "no answer from the exchange"
    assert orch.connector_service.loaded == {}
    go_on.set()
    await asyncio.sleep(0.01)
    assert set(orch.connector_service.loaded) == {"nonkyc"}


@pytest.mark.parametrize("second_controller, connector_name, reason", [
    ("connector_name: other\ntrading_pair: XMR-USDT\n", "other", "no connector 'other' for the account 'acct'"),
    ("connector_name: known\ntrading_pair: XMR-USDT\n", "known", "no way to ask 'known'"),
    ("connector_name: nonkyc\n", "nonkyc", "'second.yml' names no connector and pair (KeyError)"),
    ("connector_name: nonkyc\ntrading_pair: [XMR-USDT]\n", "nonkyc", "'second.yml' names no connector and pair (TypeError)"),
    ("connector_name: [\n", "nonkyc", "'second.yml' names no connector and pair (ParserError)"),
    ("", "nonkyc", "'second.yml' names no connector and pair (TypeError)"),
], ids=["no_connector", "exchange_without_a_question", "no_pair", "pair_is_no_text", "broken", "empty"])
async def test_one_market_that_cannot_be_asked_for_is_enough(
        db, bots_dir, second_controller, connector_name, reason):  # noqa: F811
    add_controller(bots_dir, second_controller)
    orch = make_orchestrator(db, StubMQTT())
    connectors = {"nonkyc": StubExchange(), "known": StubExchange()}
    orch.connector_service = SimpleNamespace(
        get_account_connectors=lambda account: connectors, list_available_credentials=lambda account: [])

    run, ev = await retire(db, orch=orch, markets=[MARKET, (connector_name, "XMR-USDT")])

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"].startswith("the exchange cannot be asked: ")
    assert reason in ev["zero_open_orders_basis"]
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]


@pytest.mark.parametrize("script_config, reason", [
    ("controllers_config: [ladder.yml, second.yml]\n", "files that are not there: second.yml"),
    ("controllers_config: [\n", "'bot1.yml' does not tell the bot's controllers (ParserError)"),
    ("", "'bot1.yml' does not tell the bot's controllers (AttributeError)"),
    (None, "no script config"),
], ids=["one_file_gone", "broken", "empty", "no_script_config"])
async def test_a_controller_that_may_be_missing_leaves_the_orders_unconfirmed(db, bots_dir, script_config, reason):  # noqa: F811
    """The exchange shows no order on the pair of the controller that is left. The other one could have some elsewhere."""
    script = bots_dir / "instances" / "bot1" / "conf" / "scripts" / "bot1.yml"
    if script_config is None:
        script.unlink()
    else:
        script.write_text(script_config)

    run, ev = await retire(db)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert reason in ev["zero_open_orders_basis"]
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]


@pytest.mark.parametrize("keys, reason", [
    ("connector: nonkyc\n# another account of the exchange\n", "are not those of the bot any more"),
    (None, "could not be compared with those of the bot (FileNotFoundError)"),
], ids=["replaced", "gone"])
async def test_other_keys_of_the_account_leave_the_orders_unconfirmed(db, bots_dir, keys, reason):  # noqa: F811
    """The bot goes on with the keys that it was deployed with. The API asks with those that the account has now, and
    sees no open order there."""
    file = bots_dir / "credentials" / "acct" / "connectors" / "nonkyc.yml"
    if keys is None:
        file.unlink()
    else:
        file.write_text(keys)

    run, ev = await retire(db)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert reason in ev["zero_open_orders_basis"]
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]


async def test_a_bot_without_controllers_cannot_be_asked_for(db, bots_dir):  # noqa: F811
    shutil.rmtree(bots_dir / "instances" / "bot1" / "conf")

    run, ev = await retire(db)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "no controller file" in ev["zero_open_orders_basis"]


# ===========================================================================
# The archive is read back before anything goes
# ===========================================================================

STATE, PURSE = b'{"rungs": 3}', b'{"records": []}'


@pytest.fixture
def instance(bots_dir, bot1_folder):  # noqa: F811
    folder = bots_dir / "instances" / "bot1"
    (folder / "data").mkdir()
    (folder / "data" / "ladder.json").write_bytes(STATE)
    (folder / "data" / "ladder_purse.json").write_bytes(PURSE)
    return folder


def files_in(folder):
    return {path.relative_to(folder).as_posix(): path.read_bytes() for path in folder.rglob("*") if path.is_file()}


def what_is_kept(files):
    """What the evidence has to say about these files."""
    return {
        "files": len(files),
        "bytes": sum(len(content) for content in files.values()),
        "sha256": {"data/ladder.json": hashlib.sha256(STATE).hexdigest(),
                   "data/ladder_purse.json": hashlib.sha256(PURSE).hexdigest()},
    }


class FakeS3:
    def __init__(self, stores=lambda content: content):
        self.stores = stores
        self.objects = {}

    def upload_file(self, path, bucket, key):
        self.objects[key] = self.stores(Path(path).read_bytes())

    def download_file(self, bucket, key, path):
        Path(path).write_bytes(self.objects[key])


def archiver_with_s3(s3=None):
    archiver = BotArchiver()
    archiver.s3 = s3 or FakeS3()
    return archiver


async def test_a_local_archive_is_complete_and_written_down(db, bots_dir, instance):  # noqa: F811
    files = files_in(instance)

    run, ev = await retire(db, archiver=BotArchiver())

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["archive"] == what_is_kept(files)
    assert files_in(bots_dir / "archived" / "bot1") == files
    assert os.listdir(bots_dir / "archived") == ["bot1"]
    assert os.listdir(bots_dir / "instances") == []


async def test_an_archive_in_s3_is_complete_and_written_down(db, bots_dir, instance):  # noqa: F811
    files, archiver = files_in(instance), archiver_with_s3()

    run, ev = await retire(db, archiver=archiver, archive_locally=False)

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["archive"] == what_is_kept(files)
    with tarfile.open(fileobj=io.BytesIO(archiver.s3.objects["bot1_archive.tar.gz"])) as tar:
        stored = {os.path.normpath(member.name).replace(os.sep, "/"): tar.extractfile(member).read()
                  for member in tar if member.isfile()}
    assert stored == files
    assert os.listdir(bots_dir / "archived") == []
    assert os.listdir(bots_dir / "instances") == []


def lose_the_purse(copy):
    (copy / "data" / "ladder_purse.json").unlink()


def change_the_state(copy):
    """The size stays the same."""
    (copy / "data" / "ladder.json").write_bytes(STATE.replace(b"3", b"4"))


@pytest.fixture
def damaged_copies(monkeypatch, tmp_path, request):
    """Whatever the archiver writes comes out like this."""
    def copytree(source, target, **kwargs):
        shutil.copytree(source, target, **kwargs)
        request.param(Path(target))

    def make_archive(base_name, kind, source):
        copytree(source, tmp_path / "damaged")
        return shutil.make_archive(base_name, kind, tmp_path / "damaged")

    monkeypatch.setattr(bot_archiver, "shutil", SimpleNamespace(
        copytree=copytree, make_archive=make_archive, rmtree=shutil.rmtree))


@pytest.mark.parametrize("archive_locally", [True, False], ids=["local", "s3"])
@pytest.mark.parametrize("damaged_copies, difference", [
    (lose_the_purse, "1 missing (data/ladder_purse.json)"),
    (change_the_state, "1 changed (data/ladder.json)"),
], indirect=["damaged_copies"], ids=["missing_file", "changed_file"])
async def test_an_incomplete_archive_keeps_the_container_and_the_folder(
        db, bots_dir, instance, damaged_copies, difference, archive_locally):  # noqa: F811
    files, dockermgr, archiver = files_in(instance), StubDockerManager(), archiver_with_s3()

    run, ev = await retire(db, dockermgr=dockermgr, archiver=archiver, archive_locally=archive_locally)

    assert dockermgr.remove_calls == []
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []  # nothing that could be taken for an archive
    assert archiver.s3.objects == {}
    assert (run.run_status, run.deployment_status) == ("ERROR", "DEPLOYED")
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert difference in ev["archive_error"]
    assert ev["container_kept"] is True
    assert "archived_at" not in ev and "archive" not in ev


async def test_an_upload_that_arrives_damaged_keeps_the_container_and_the_folder(db, bots_dir, instance):  # noqa: F811
    files, dockermgr = files_in(instance), StubDockerManager()

    run, ev = await retire(
        db, dockermgr=dockermgr, archiver=archiver_with_s3(FakeS3(lambda content: content[:-1])), archive_locally=False)

    assert dockermgr.remove_calls == []
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == ["bot1_archive.tar.gz"]  # complete, and never uploaded well
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "S3 does not hold the archive that was written" in ev["archive_error"]


async def test_an_archive_that_is_damaged_before_the_upload_keeps_the_container_and_the_folder(db, instance):  # noqa: F811
    """What S3 holds is then exactly what the local file holds, and still not the archive that was compared."""
    class S3(FakeS3):
        def upload_file(self, path, bucket, key):
            content = Path(path).read_bytes()
            Path(path).write_bytes(content[:-1] + bytes([content[-1] ^ 1]))
            super().upload_file(path, bucket, key)

    files, dockermgr = files_in(instance), StubDockerManager()

    run, ev = await retire(db, dockermgr=dockermgr, archiver=archiver_with_s3(S3()), archive_locally=False)

    assert dockermgr.remove_calls == []
    assert files_in(instance) == files
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "S3 does not hold the archive that was written" in ev["archive_error"]


@pytest.mark.parametrize("archive_locally", [True, False], ids=["local", "s3"])
async def test_a_journal_that_is_only_a_link_is_not_archived(db, bots_dir, instance, monkeypatch, archive_locally):  # noqa: F811
    """The archive would hold the link, and what it leads to can go with the folder."""
    purse, target = instance / "data" / "ladder_purse.json", bots_dir / "purse.json"
    purse.rename(target)
    try:
        purse.symlink_to(target)
    except OSError:  # Windows allows a link to a file only with a special right, so there a file is taken for one
        target.rename(purse)
        is_a_link = os.path.islink
        monkeypatch.setattr(os.path, "islink", lambda path: os.path.basename(path) == purse.name or is_a_link(path))
    files, dockermgr = files_in(instance), StubDockerManager()

    run, ev = await retire(db, dockermgr=dockermgr, archiver=archiver_with_s3(), archive_locally=archive_locally)

    assert dockermgr.remove_calls == []
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert "'data/ladder_purse.json' is a link" in ev["archive_error"]


def test_a_copy_that_is_not_finished_is_not_listed_as_an_archive(instance, monkeypatch):
    """When the API is ended in the middle, such a copy stays until the next attempt."""
    (instance / "data" / "bot1.sqlite").write_bytes(b"")
    listed, rename = [], os.rename

    def watched(source, target):
        listed.append((os.path.basename(source), fs_util.list_databases()))
        rename(source, target)

    monkeypatch.setattr(os, "rename", watched)

    BotArchiver().archive_locally("bot1", os.path.join("bots", "instances", "bot1"))

    archived = [os.path.join("bots", "archived", "bot1", "data", "bot1.sqlite")]
    assert listed == [(".bot1.partial", []), ("bot1", archived)]


@pytest.mark.parametrize("folders", [(".bot1.partial",), ("bot1", ".bot1.partial")], ids=["first_archive", "second_archive"])
async def test_a_copy_that_is_not_finished_cannot_be_opened_as_an_archive(bots_dir, folders):  # noqa: F811
    """It is on no list, but its path can be guessed, and every route for an archived database took it."""
    path = os.path.join("bots", "archived", *folders, "data", "bot1.sqlite")
    os.makedirs(os.path.dirname(path))
    Path(path).write_bytes(b"")

    for answer in (get_database_status(path), delete_archived_bot(path, MagicMock())):
        with pytest.raises(HTTPException) as refused:
            await answer
        assert (refused.value.status_code, refused.value.detail) == (404, f"Database path '{path}' not found")
    assert os.path.exists(path)


NEW_STATE = b'{"rungs": 4}'


@pytest.mark.parametrize("archive_locally", [True, False], ids=["local", "s3"])
@pytest.mark.parametrize("runs_on", [True, False], ids=["runs_on", "ended_again"])
@pytest.mark.parametrize("writes, reason", [(True, "1 changed (data/ladder.json)"), (False, "not known to have stayed stopped")],
                         ids=["writes", "writes_nothing"])
async def test_a_bot_that_is_started_during_the_archive_keeps_its_folder(
        db, bots_dir, instance, monkeypatch, archive_locally, runs_on, writes, reason):  # noqa: F811
    """Docker started it again when the archive was complete. The archive no longer held all that the bot had written,
    and the folder was deleted, also under a bot that trades."""
    dockermgr, mqtt, rename = StubDockerManager(), StubMQTT(), os.rename
    orch = make_orchestrator(db, mqtt)

    def start_again():
        dockermgr.started_at = datetime.now(timezone.utc).isoformat()
        if runs_on:
            dockermgr.status = "running"
        if writes:
            (instance / "data" / "ladder.json").write_bytes(NEW_STATE)

    class S3(FakeS3):
        def upload_file(self, path, bucket, key):
            super().upload_file(path, bucket, key)
            start_again()

    def publish(source, target):
        rename(source, target)
        if os.path.basename(source) == ".bot1.partial":
            start_again()

    monkeypatch.setattr(os, "rename", publish)
    files = files_in(instance)

    run, ev = await retire(
        db, dockermgr=dockermgr, orch=orch, archiver=archiver_with_s3(S3()), archive_locally=archive_locally)

    assert files_in(instance) == {**files, **({"data/ladder.json": NEW_STATE} if writes else {})}
    assert os.listdir(bots_dir / "archived") == []  # the next archive would go into this one
    assert dockermgr.remove_calls == []
    assert (run.run_status, run.deployment_status) == ("CREATED" if runs_on else "ERROR", "DEPLOYED")
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert reason in ev["archive_error"]
    assert ev["container_kept"] is True
    assert "archived_at" not in ev and "state_flushed_at" not in ev
    assert ev["earlier_exit"]["state_flushed_at"] is not None
    assert ("bot1" in orch.active_bots) == runs_on
    assert mqtt.cleared == ([] if runs_on else ["bot1"])
    if runs_on:
        assert "before the end of the archive (status: running)" in ev["failure"]


async def test_a_container_that_cannot_be_looked_at_keeps_its_folder(db, bots_dir, instance):  # noqa: F811
    """Docker answers when the bot exits and before the archive, and no longer when the folder is to be deleted."""
    files, dockermgr = files_in(instance), RestartableDocker(silent_from=3)

    run, ev = await retire(db, dockermgr=dockermgr, archiver=BotArchiver())

    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []
    assert dockermgr.remove_calls == []
    assert (run.run_status, run.retirement_status) == ("CREATED", RETIREMENT_UNVERIFIED)
    assert "(status: docker_error)" in ev["failure"]


async def test_the_archive_of_an_interrupted_attempt_is_recognised(db, bots_dir, instance):  # noqa: F811
    """The API ended when the archive had its name and the folder was still there. The next attempt put a second copy into
    the first, and no bot could go on from either."""
    files, archive = files_in(instance), bots_dir / "archived" / "bot1"
    shutil.copytree(instance, archive)

    run, ev = await retire(db, archiver=BotArchiver())

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["archive"] == what_is_kept(files)
    assert files_in(archive) == files
    assert not instance.exists()
    candidates = _enumerate_candidate_instances(bots_dir, "another")
    assert [(name, origin) for name, _, origin in candidates] == [("bot1", "archived")]


@pytest.mark.parametrize("damaged_copies", [lose_the_purse], indirect=True)
async def test_the_route_that_removes_a_container_archives_first(instance, damaged_copies):
    """It removed the container and then found out that it had no archive."""
    files, dockermgr = files_in(instance), StubDockerManager()

    with pytest.raises(HTTPException) as failed:
        await remove_container("bot1", archive_locally=True, docker_service=dockermgr, bot_archiver=BotArchiver())

    assert failed.value.status_code == 500
    assert dockermgr.remove_calls == []
    assert files_in(instance) == files


class Container:
    """One container behind the real DockerService. ``when_stopped`` is its status after a stop. Docker answers with
    the ``remove_errors`` to the first requests to remove it."""

    name = "bot1"

    def __init__(self, status, when_stopped="exited", remove_errors=()):
        self.status = status
        self.when_stopped = when_stopped
        self.remove_errors = list(remove_errors)
        self.attrs = {"State": {"StartedAt": "2020-01-01T00:00:00.123456789Z"}}
        self.done = []

    def stop(self, timeout):
        assert timeout == 60  # the time that a bot has for its orders and its records
        self.done.append("stop")
        if isinstance(self.when_stopped, Exception):
            raise self.when_stopped

    def reload(self):
        self.status = self.when_stopped

    def remove(self, force=False):
        assert force is False  # Docker then refuses it for a container that runs
        self.done.append("remove")
        if self.remove_errors:
            raise self.remove_errors.pop(0)

    def service(self):
        service = DockerService.__new__(DockerService)
        service.client = SimpleNamespace(containers=SimpleNamespace(
            get=lambda name: self, list=lambda **kwargs: [self] if self.status == "exited" else []))
        return service


@pytest.mark.parametrize("status, done", [
    ("running", ["stop", "archive", "remove"]), ("exited", ["archive", "remove"]), ("created", ["archive", "remove"])])
async def test_the_route_that_removes_a_container_stops_the_bot_first(bots_dir, instance, status, done):  # noqa: F811
    """What a bot writes after the archive would be lost, and it would trade on without its folder."""
    files, container = files_in(instance), Container(status)

    class Archiver(BotArchiver):
        def archive_locally(self, *args, **kwargs):
            container.done.append("archive")
            return super().archive_locally(*args, **kwargs)

    answer = await remove_container(
        "bot1", archive_locally=True, docker_service=container.service(), bot_archiver=Archiver())

    assert answer["success"] is True
    assert container.done == done
    assert files_in(bots_dir / "archived" / "bot1") == files


@pytest.mark.parametrize("when_stopped", ["running", DockerException("private detail"), ReadTimeout("private detail")],
                         ids=["still_runs", "an_error", "no_answer"])
async def test_a_bot_that_does_not_stop_keeps_its_folder_and_its_container(bots_dir, instance, when_stopped):  # noqa: F811
    files, container = files_in(instance), Container("running", when_stopped)

    with pytest.raises(HTTPException) as failed:
        await remove_container(
            "bot1", archive_locally=True, docker_service=container.service(), bot_archiver=BotArchiver())

    assert failed.value.status_code == 502
    assert "private detail" not in failed.value.detail
    assert container.done == ["stop"]
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []


async def test_the_cleanup_archives_before_it_removes(bots_dir, instance):  # noqa: F811
    files, container = files_in(instance), Container("exited")

    answer = await clean_exited_containers(container.service())

    assert answer["success"] is True
    assert container.done == ["remove"]
    assert files_in(bots_dir / "archived" / "bot1") == files
    assert not instance.exists()


@pytest.mark.parametrize("damaged_copies", [lose_the_purse], indirect=True)
async def test_the_cleanup_keeps_a_container_whose_archive_fails(db, instance, damaged_copies):  # noqa: F811
    """The retirement kept it for that reason. The next cleanup removed it, and the container's own log with it."""
    files, container = files_in(instance), Container("exited")
    _, ev = await retire(db, archiver=BotArchiver())
    assert ev["container_kept"] is True

    with pytest.raises(HTTPException) as failed:
        await clean_exited_containers(container.service())

    assert failed.value.status_code == 500
    assert "Kept, because the archive failed: ['bot1']" in failed.value.detail
    assert container.done == []
    assert files_in(instance) == files


async def by_the_route(container):
    return await remove_container(
        "bot1", archive_locally=True, docker_service=container.service(), bot_archiver=BotArchiver())


async def by_the_cleanup(container):
    return await clean_exited_containers(container.service())


@pytest.mark.parametrize("remove", [by_the_route, by_the_cleanup])
async def test_a_container_that_docker_does_not_remove_keeps_its_folder(bots_dir, instance, remove):  # noqa: F811
    """The folder was gone by then, and without it no route finds the container again."""
    files, container = files_in(instance), Container("exited", remove_errors=[DockerException("private detail")])

    with pytest.raises(HTTPException) as failed:
        await remove(container)

    assert failed.value.status_code == 502
    assert "private detail" not in failed.value.detail
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []

    assert (await remove(container))["success"] is True
    assert container.done == ["remove", "remove"]
    assert files_in(bots_dir / "archived" / "bot1") == files
    assert not instance.exists()


@pytest.mark.parametrize("remove", [by_the_route, by_the_cleanup])
async def test_a_container_that_is_started_during_its_archive_is_not_removed(
        bots_dir, instance, monkeypatch, remove):  # noqa: F811
    """It has ended again, so Docker would remove it, and with it the only log of what the bot did meanwhile."""
    files, container, rename = files_in(instance), Container("exited"), os.rename

    def publish(source, target):
        rename(source, target)
        if os.path.basename(source) == ".bot1.partial":
            container.attrs = {"State": {"StartedAt": "2020-01-02T00:00:00.123456789Z"}}

    monkeypatch.setattr(os, "rename", publish)

    with pytest.raises(HTTPException) as failed:
        await remove(container)

    assert failed.value.status_code == 500
    assert container.done == []
    assert files_in(instance) == files
    assert os.listdir(bots_dir / "archived") == []


def test_a_second_archive_of_a_name_goes_into_the_first(bots_dir, instance):  # noqa: F811
    """As before, when it is another one. resume_service refuses to choose between the two. A third one has no place and
    changes nothing."""
    files, source = files_in(instance), os.path.join("bots", "instances", "bot1")
    first, second = bots_dir / "archived" / "bot1", bots_dir / "archived" / "bot1" / "bot1"
    shutil.copytree(instance, bots_dir / "again")

    def make_the_folder_again(state):
        shutil.copytree(bots_dir / "again", instance)
        (instance / "data" / "ladder.json").write_bytes(state)
        return files_in(instance)

    BotArchiver().archive_locally("bot1", source)
    changed = make_the_folder_again(NEW_STATE)
    BotArchiver().archive_locally("bot1", source)
    assert files_in(second) == changed
    assert {name: content for name, content in files_in(first).items() if not name.startswith("bot1/")} == files

    make_the_folder_again(NEW_STATE)  # an interrupted attempt leaves it like this
    BotArchiver().archive_locally("bot1", source)
    assert files_in(second) == changed
    assert not instance.exists()

    third = make_the_folder_again(b'{"rungs": 5}')
    with pytest.raises(ArchiveError, match="not overwritten"):
        BotArchiver().archive_locally("bot1", source)
    assert files_in(instance) == third
    assert files_in(second) == changed
