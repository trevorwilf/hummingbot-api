"""Which orders are open on robinhood, webull and crypto_com, as the retirement of a bot asks for it.

The engine may not have these connectors, so the connectors here are fakes with the one method that is asked, and the error
of the bot is known only by its name. The question, the count and the state machine of the retirement are the real ones, with
the stand-ins of test_retirement_fsm for the bot and Docker. All ids are made up.
"""
import asyncio
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest
import yaml

from database.repositories.bot_run_repository import RETIREMENT_UNVERIFIED, RETIREMENT_VERIFIED
from services import bots_orchestrator
from services.open_orders_source import OpenOrdersNotAskable, open_orders_on_exchange
from test_retirement_fsm import (  # noqa: F401
    FAST,
    StubArchiver,
    StubDockerManager,
    StubExchange,
    StubMQTT,
    bots_dir,
    db,
    evidence_of,
    fetch_run,
    host_bots_path,
    make_deployment_files,
    make_orchestrator,
    open_order,
    run_fsm,
    seed_bot_run,
)

POLLED = ["robinhood", "webull", "crypto_com"]
PAIR = "BTC-USD"
OTHER_PAIR = "ETH-USD"
OWN_ID = "0f" * 16
WITHOUT_ID = "no-client-id:made-up-7"  # what the connectors give for an order without a client order id
SILENCE = object()

# For a test whose questions come to an end by themselves, so that a slow machine changes nothing.
PATIENT = replace(FAST, zero_open_orders_timeout=10)


class PolledAnswerIncompleteError(Exception):
    """Has the name of the bot's error, which this API cannot import."""


class PolledConnector:
    """Gives one answer after the other, and the last one again and again. It has nothing else that could be asked.

    An answer can be a dictionary with one for each pair. It takes ``waits`` seconds in which other things can run, and
    then ``works`` seconds in which nothing else can."""

    client_order_id_prefix = ""

    def __init__(self, *answers, waits=0, works=0):
        self.answers = list(answers)
        self.waits = waits
        self.works = works
        self.asked = []
        self.given_up = 0

    async def open_order_ids_on_exchange(self, trading_pair):
        self.asked.append(trading_pair)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, dict):
            answer = answer[trading_pair]
        if answer is SILENCE or self.waits:
            try:
                await (asyncio.Event().wait() if answer is SILENCE else asyncio.sleep(self.waits))
            except asyncio.CancelledError:
                self.given_up += 1
                raise
        if self.works:
            time.sleep(self.works)
        if isinstance(answer, Exception):
            raise answer
        return list(answer)


def deploy(bots_dir, markets):  # noqa: F811
    """The folder of "bot1" with one controller on each market, and the same made-up keys for the bot and the account."""
    make_deployment_files(bots_dir, "bot1", [f"{name}-{pair}.yml" for name, pair in markets])
    conf = bots_dir / "instances" / "bot1" / "conf"
    (conf / "controllers").mkdir()
    for name, pair in markets:
        (conf / "controllers" / f"{name}-{pair}.yml").write_text(yaml.safe_dump({
            "id": f"{name}-{pair}", "controller_name": "pmm_simple", "connector_name": name, "trading_pair": pair}))
        for keys in (conf / "connectors", bots_dir / "credentials" / "acct" / "connectors"):
            (keys / f"{name}.yml").write_text(f"connector: {name}\n")


async def retire(db, bots_dir, connectors, timeouts=FAST, pairs=(PAIR,)):  # noqa: F811
    """Retire "bot1", which trades on these exchanges, on each of them with all ``pairs``. Everything but their answers
    works and is clean."""
    markets = [(name, pair) for name in connectors for pair in pairs]
    deploy(bots_dir, markets)
    await seed_bot_run(db, markets=markets)
    orch = make_orchestrator(db, StubMQTT())
    orch.connector_service = SimpleNamespace(
        get_account_connectors=lambda account: connectors if account == "acct" else {},
        list_available_credentials=lambda account: [])
    await run_fsm(orch, StubDockerManager(), StubArchiver(), timeouts=timeouts)
    run = await fetch_run(db)
    return run, evidence_of(run)


# ==================== The question ====================

@pytest.mark.parametrize("connector_name", POLLED)
async def test_the_texts_come_as_the_connector_gives_them(connector_name):
    """Two orders can have the same client order id. They stay two."""
    connector = PolledConnector([OWN_ID, WITHOUT_ID, "by-hand", OWN_ID])

    answer = await open_orders_on_exchange(connector, connector_name, PAIR, answer_timeout=5)

    assert answer == [OWN_ID, WITHOUT_ID, "by-hand", OWN_ID]
    assert connector.asked == [PAIR]


@pytest.mark.parametrize("connector_name", POLLED)
async def test_a_complete_answer_without_an_order_is_an_empty_list(connector_name):
    assert await open_orders_on_exchange(PolledConnector([]), connector_name, PAIR, answer_timeout=5) == []


@pytest.mark.parametrize("connector_name", POLLED)
async def test_an_incomplete_answer_is_an_error_and_not_a_list(connector_name):
    connector = PolledConnector(PolledAnswerIncompleteError("a page is missing"))

    with pytest.raises(PolledAnswerIncompleteError):
        await open_orders_on_exchange(connector, connector_name, PAIR, answer_timeout=5)

    assert connector.asked == [PAIR]  # whether to ask again is for the caller to say


@pytest.mark.parametrize("connector_name", POLLED)
async def test_a_connector_that_does_not_answer_in_time_is_given_up(connector_name):
    connector = PolledConnector(SILENCE)

    with pytest.raises(TimeoutError):
        await open_orders_on_exchange(connector, connector_name, PAIR, answer_timeout=0.02)

    assert (connector.asked, connector.given_up) == ([PAIR], 1)  # and it does not go on behind the caller's back


@pytest.mark.parametrize("connector_name", POLLED)
async def test_the_caller_says_how_long_to_wait(connector_name):
    """The same answer comes too late for the one question and in time for the other."""
    too_late, in_time = PolledConnector([], waits=0.1), PolledConnector([], waits=0.1)

    with pytest.raises(TimeoutError):
        await open_orders_on_exchange(too_late, connector_name, PAIR, answer_timeout=0.02)
    assert too_late.given_up == 1  # when the time was over, and not after the answer had come

    assert await open_orders_on_exchange(in_time, connector_name, PAIR, answer_timeout=30) == []
    assert in_time.given_up == 0


@pytest.mark.parametrize("connector_name", POLLED)
async def test_a_late_answer_does_not_count_if_nothing_could_interrupt_the_connector(connector_name):
    connector = PolledConnector([], works=0.1)

    with pytest.raises(TimeoutError):
        await open_orders_on_exchange(connector, connector_name, PAIR, answer_timeout=0.02)

    assert connector.given_up == 0  # it has answered, only too late


@pytest.mark.parametrize("connector_name", ["kraken", "mexc"])
async def test_an_exchange_without_a_question_still_has_none(connector_name):
    connector = PolledConnector([])

    with pytest.raises(OpenOrdersNotAskable, match=f"no way to ask '{connector_name}'"):
        await open_orders_on_exchange(connector, connector_name, PAIR, answer_timeout=5)

    assert connector.asked == []


# ==================== The retirement ====================

@pytest.mark.parametrize("connector_name", POLLED)
async def test_no_open_order_verifies_the_retirement(db, bots_dir, connector_name):  # noqa: F811
    connector = PolledConnector([])

    run, ev = await retire(db, bots_dir, {connector_name: connector})

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert ev["zero_open_orders_basis"] == "the exchange shows no open order of the bot"
    assert connector.asked == [PAIR] * 2  # and again after the drain


@pytest.mark.parametrize("connector_name", POLLED)
async def test_an_order_without_a_client_order_id_blocks_the_retirement(db, bots_dir, connector_name):  # noqa: F811
    run, ev = await retire(db, bots_dir, {connector_name: PolledConnector([WITHOUT_ID])})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1
    assert ev["zero_open_orders_basis"] == "timeout"
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]
    assert "failed_reads" not in ev  # the order is the only reason


@pytest.mark.parametrize("connector_name", POLLED)
async def test_every_order_of_the_pair_counts_whoever_placed_it(db, bots_dir, connector_name):  # noqa: F811
    """No prefix tells the orders of a bot from others on these exchanges."""
    connector = PolledConnector([OWN_ID, "by-hand", "HBOT-of-another-bot", WITHOUT_ID])

    run, ev = await retire(db, bots_dir, {connector_name: connector})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 4


@pytest.mark.parametrize("connector_name", POLLED)
@pytest.mark.parametrize("pair_with_order", [PAIR, OTHER_PAIR])
async def test_an_order_on_any_pair_of_the_bot_blocks_the_retirement(
        db, bots_dir, connector_name, pair_with_order):  # noqa: F811
    """The bot trades two pairs on the exchange, and only one of them has an open order."""
    connector = PolledConnector({PAIR: [], OTHER_PAIR: [], pair_with_order: [WITHOUT_ID]})

    run, ev = await retire(db, bots_dir, {connector_name: connector}, pairs=(PAIR, OTHER_PAIR))

    assert set(connector.asked) == {PAIR, OTHER_PAIR}
    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 1
    assert ev["zero_open_orders_basis"] == "timeout"


@pytest.mark.parametrize("connector_name", POLLED)
@pytest.mark.parametrize("answer, error", [
    (PolledAnswerIncompleteError("private detail"), "PolledAnswerIncompleteError"),
    (SILENCE, "TimeoutError"),
    (ConnectionError("private detail"), "ConnectionError"),
], ids=["incomplete", "silent", "another_error"])
async def test_an_answer_that_is_not_complete_is_never_zero_open_orders(
        db, bots_dir, monkeypatch, connector_name, answer, error):  # noqa: F811
    monkeypatch.setattr(bots_orchestrator, "_EXCHANGE_ANSWER_TIMEOUT", 0.02)

    run, ev = await retire(db, bots_dir, {connector_name: PolledConnector(answer)})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"] == "no answer from the exchange"
    assert ev["open_orders_remaining"] is None
    assert {failed["error"] for failed in ev["failed_reads"]} == {error}
    assert ev["missing_evidence"] == ["zero_open_orders_confirmed_at", "fills_drained_at"]
    assert "private detail" not in run.retirement_evidence


async def test_a_connector_without_the_method_proves_nothing(db, bots_dir):  # noqa: F811
    """An engine from before the method."""
    run, ev = await retire(db, bots_dir, {"webull": SimpleNamespace(client_order_id_prefix="")})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["zero_open_orders_basis"] == "no answer from the exchange"
    assert {failed["error"] for failed in ev["failed_reads"]} == {"AttributeError"}


async def test_an_order_that_ends_during_the_wait_blocks_no_longer(db, bots_dir):  # noqa: F811
    connector = PolledConnector([WITHOUT_ID], [WITHOUT_ID], [])

    run, ev = await retire(db, bots_dir, {"robinhood": connector}, timeouts=PATIENT)

    assert run.retirement_status == RETIREMENT_VERIFIED
    assert len(connector.asked) == 4


async def test_an_incomplete_answer_stays_in_the_evidence_when_the_next_one_is_complete(db, bots_dir):  # noqa: F811
    """The question is asked again. As with every other exchange, a read that failed keeps the run from being verified."""
    connector = PolledConnector(PolledAnswerIncompleteError(), [])

    run, ev = await retire(db, bots_dir, {"crypto_com": connector}, timeouts=PATIENT)

    assert ev["zero_open_orders_confirmed_at"] is not None
    assert [failed["error"] for failed in ev["failed_reads"]] == ["PolledAnswerIncompleteError"]
    assert "missing_evidence" not in ev  # the failed read is the only reason
    assert run.retirement_status == RETIREMENT_UNVERIFIED


@pytest.mark.parametrize("after_the_drain, remaining", [([WITHOUT_ID], 1), (PolledAnswerIncompleteError(), None)],
                         ids=["an_order_turns_up", "incomplete"])
async def test_the_answer_after_the_drain_has_to_be_empty_too(db, bots_dir, after_the_drain, remaining):  # noqa: F811
    """The list of Webull is documented as delayed, so an order can turn up in it late."""
    run, ev = await retire(db, bots_dir, {"webull": PolledConnector([], after_the_drain)})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["orders_active_after_drain"] == remaining
    assert ev["missing_evidence"] == ["fills_drained_at"]


async def test_one_exchange_without_an_answer_is_enough(db, bots_dir):  # noqa: F811
    """The other one has answered that no order is open there."""
    connectors = {"crypto_com": PolledConnector([]), "webull": PolledConnector(PolledAnswerIncompleteError())}

    run, ev = await retire(db, bots_dir, connectors)

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] is None
    assert connectors["crypto_com"].asked != []


# ==================== NonKYC ====================

async def test_the_question_for_nonkyc_is_the_same_as_before():
    """Two requests, for the active orders and for the newest ones, and None for an order without a client order id."""
    class Nonkyc:
        requests = []

        async def exchange_symbol_associated_to_pair(self, trading_pair):
            return {"XMR-USDT": "XMR/USDT"}[trading_pair]

        async def _api_get(self, **request):
            self.requests.append(request)
            active = [open_order(None, "1"), open_order("HBOT-1", "2"), open_order("HBOT-2", "3", symbol="BTC/USDT")]
            newest = [open_order("HBOT-3", "4", status="Partly Filled"), open_order("HBOT-4", "5", status="Filled")]
            return {"active": active, "all": active + newest}[request["params"]["status"]]

        async def open_order_ids_on_exchange(self, trading_pair):
            raise AssertionError("This is the question for the other connectors")

    answer = await open_orders_on_exchange(Nonkyc(), "nonkyc", "XMR-USDT", answer_timeout=5)

    assert answer == [None, "HBOT-1", "HBOT-3"]
    assert Nonkyc.requests == [
        {"path_url": "/account/orders", "params": {"market": "XMR/USDT", "status": status, "limit": "3000"},
         "is_auth_required": True} for status in ("active", "all")]


async def test_on_nonkyc_still_only_the_orders_of_a_bot_count(db, bots_dir):  # noqa: F811
    """The bot trades on webull too. There the order without a client order id counts, and on NonKYC it does not."""
    nonkyc = StubExchange([
        open_order(None, "1", symbol="BTC/USD"), open_order("by-hand", "2", symbol="BTC/USD"),
        open_order("HBOT-1", "3", symbol="BTC/USD")])

    run, ev = await retire(db, bots_dir, {"nonkyc": nonkyc, "webull": PolledConnector([WITHOUT_ID])})

    assert run.retirement_status == RETIREMENT_UNVERIFIED
    assert ev["open_orders_remaining"] == 2
