"""The copied checks of the ladder's state file, compared with the engine that is installed (API-3.3).

``services/ledger_envelope_contract.py`` says before a deployment what the ladder will say when it loads the file. A file that
the ladder sets aside must be refused, and one that it accepts must not be. So the ladder's own ``_validate_loaded_state`` and
the copy get the same files here, and both have to give the answer that is written down.
"""
import json
import re
from decimal import Decimal
from pathlib import Path
from types import CodeType, SimpleNamespace

import pytest

from controllers._shared import purse_ledger
from controllers.market_making.range_inventory_ladder import RangeInventoryLadderConfig, RangeInventoryLadderController
from ledger_fixtures import (
    CURRENT_LEDGER_SCHEMA_VERSION, file_of_the_running_build, running_build_ledger, valid_ledger_payload,
)
from services import ledger_envelope_contract as ledger_contract
from services import purse_envelope_contract as purse_contract

NOW = 1700000000
LATEST = NOW + 86400
CONFIG = {
    "id": "ctrl_a", "controller_name": "range_inventory_ladder", "controller_type": "market_making",
    "connector_name": "nonkyc", "trading_pair": "XMR-USDT"}
REMOVED = "<removed>"
NAN, INFINITY = float("nan"), float("inf")


class Ladder:
    """What the engine's check of the state file reads of its ladder (``upgrade/ENGINE_REFERENCE.md``). The constants and the
    logger come from the engine's class. A field that the config leaves out has the default of the engine's config."""

    def __init__(self, config):
        defaults = RangeInventoryLadderConfig.model_fields
        self.config = SimpleNamespace(**{name: config[name] if name in config else defaults[name].default for name in CONFIG})
        self.market_data_provider = SimpleNamespace(time=lambda: NOW)
        self.state_path = Path("state.json")

    def __getattr__(self, name):
        return getattr(RangeInventoryLadderController, name)


def refusals(state, config=None):
    """Why the engine sets the state file aside, and why the API refuses it. None stands for a file that is accepted."""
    config = CONFIG if config is None else config
    text = json.dumps(state)
    ladder = Ladder(config)
    try:
        RangeInventoryLadderController._validate_loaded_state(ladder, json.loads(text))
        engine = None
    except (ValueError, ArithmeticError) as exc:  # anything else is a mistake of this test
        engine = str(exc)
    api = ledger_contract.classify_ledger_envelope(
        json.loads(text), canonical_controller_id=config["id"], staged_config=config, now_timestamp=NOW)
    return engine, None if api.is_valid else api.reason


def accepted(state, config=None):
    """The two answers: whether the engine accepts the state file, and whether the API does."""
    engine, api = refusals(state, config)
    return engine is None, api is None


def changed(field, value):
    state = running_build_ledger()
    if value == REMOVED:
        del state[field]
    else:
        state[field] = value
    return state


def other_answers(changes, expected):
    """The changes to the state file after which one of the two does not give the expected answer, with both reasons."""
    return [(field, value, *refusals(changed(field, value))) for field, value in changes
            if accepted(changed(field, value)) != (expected, expected)]


def with_values(names, values):
    return [(name, value) for name in names for value in values]


NUMBERS = ledger_contract.NUMERIC_LEDGER_FIELDS
EVENT_NUMBERS = ledger_contract.REANCHOR_EVENT_NUMBERS
IDENTITY = ("controller_name", "controller_type", "controller_id", "connector_name", "trading_pair", "base_asset", "quote_asset")
OWNED = ledger_contract.OPTIONAL_MONETARY_LEDGER_FIELDS
AMOUNTS = ledger_contract.OPTIONAL_AMOUNT_LEDGER_FIELDS
TIMES = ledger_contract.OPTIONAL_TIME_LEDGER_FIELDS
TOKENS = ledger_contract.OPTIONAL_TOKEN_LEDGER_FIELDS

ORDER_LEFT_OPEN = {
    "connector": "nonkyc", "order_id": "HBOT-1", "executor_id": "executor-1", "filled_base": "0.5", "filled_quote": "75",
    "trade_ids": ["trade-1"], "booked_base": "0.5", "booked_quote": "75", "booked_fees": "0.1"}

ACCEPTED = {
    "version": with_values(["schema_version"], [6, 7, 8, 9, 10, "10", " 10 ", 10.0, 10.9]),
    "numbers": [*with_values(NUMBERS, ["0", 0, 1.5, "1e3", " 12 ", "-0"]), ("initialized_timestamp", LATEST)],
    "owned": with_values(OWNED, [REMOVED, "0", 1.5]),
    "fills": [
        *with_values(["tracked_fill_executor_ids"], [REMOVED, None, "text"]),
        *with_values(["booked_fill_progress"], [
            REMOVED, None, {}, {"executor-1": {}}, {"executor-1": {"base": "", "quote": None, "fees": 1}},
            {"executor-1": {"fees": "-1"}}, {"executor-1": {"native_fees": {}}},
            {"executor-1": {"native_fees": {"USDT": "-0.01", "XMR": "0.002", "BNB": 0}}}])],
    "reanchor events": with_values(["reanchor_events"], [
        REMOVED, None, [], [{}], [{"ts": -1, "overclaim_quote": "-5"}], [{"classification": None, "a new field": []}]]),
    "amounts": with_values(AMOUNTS, [REMOVED, None, "", "0", 1.5, "1e3"]),
    "times": with_values(TIMES, [REMOVED, None, 0, "1.5", LATEST]),
    "tokens": with_values(TOKENS, [REMOVED, None, "", "token"]),
    "pending flow": with_values(["pending_flow_record"], [
        REMOVED, None, {"token": "token"}, {"token": "token", "native_amount": NAN}]),
    "purse marker": with_values(["purse_initialized"], [REMOVED, True, False]),
    # The order that HB-4.3 names in the state. The engine does not check this field when it loads the file.
    "order left open": with_values(["unresolved_orders"], [None, [], [ORDER_LEFT_OPEN], "text", [{"filled_base": NAN}]]),
    "a later build": [("a_field_of_a_later_build", {"any": "thing"})],
}

NO_NUMBERS = ["text", NAN, INFINITY, "-1", -0.5, True, [], {}]
REFUSED = {
    "required": with_values(sorted(ledger_contract.REQUIRED_LEDGER_KEYS), [REMOVED, None]),
    "version": with_values(["schema_version"], [5, 11, 0, -10, "", "ten", "10.0", True, [10], NAN, INFINITY]),
    "identity": [*with_values(IDENTITY, ["", "other", 5, ["XMR"]]), ("controller_id", " ctrl_a ")],
    "initialized": with_values(["initialized"], [False, 1, "true"]),
    "numbers": [*with_values(NUMBERS, ["", *NO_NUMBERS]), ("initialized_timestamp", LATEST + 1)],
    "owned": with_values(OWNED, [None, "", *NO_NUMBERS]),
    "fills": [
        *with_values(["booked_fill_progress"], [[], "text", 0, {"executor-1": None}, {"executor-1": []}]),
        *[("booked_fill_progress", {"executor-1": {name: value}})
          for name in ("base", "quote", "fees") for value in ("text", NAN)],
        *[("booked_fill_progress", {"executor-1": {name: "-1"}}) for name in ("base", "quote")],
        *[("booked_fill_progress", {"executor-1": {"native_fees": value}}) for value in (None, [], "text")],
        *[("booked_fill_progress", {"executor-1": {"native_fees": {"USDT": "0.01", "XMR": value}}})
          for value in ("", None, "text", NAN, INFINITY)]],
    "reanchor events": [
        *with_values(["reanchor_events"], [{}, "text", 0, [None], ["text"], [{}, []]]),
        *[("reanchor_events", [{name: value}]) for name in EVENT_NUMBERS for value in (None, "", "text", NAN, INFINITY)]],
    "amounts": with_values(AMOUNTS, NO_NUMBERS),
    "times": with_values(TIMES, ["", LATEST + 1, *NO_NUMBERS]),
    "tokens": with_values(TOKENS, [5, True, [], {}]),
    "pending flow": with_values(["pending_flow_record"], [
        [], "text", False, {}, {"token": None}, {"token": ""}, {"token": 5}]),
    "purse marker": with_values(["purse_initialized"], [None, 0, 1, "true"]),
}


@pytest.mark.parametrize("group", ACCEPTED)
def test_a_file_that_the_engine_accepts_is_accepted(group):
    assert other_answers(ACCEPTED[group], expected=True) == []


@pytest.mark.parametrize("group", REFUSED)
def test_a_file_that_the_engine_sets_aside_is_refused(group):
    assert other_answers(REFUSED[group], expected=False) == []


@pytest.mark.parametrize("state", [None, [], "text", 10, {}])
def test_what_is_no_state_file_is_refused(state):
    assert accepted(state) == (False, False)


@pytest.mark.parametrize("pair, assets, answer", [
    ("SOL-", ("SOL", ""), True), ("XMRUSDT", ("XMR", "USDT"), False), ("A-B-C", ("A-B", "C"), False)])
def test_the_pair_is_split_as_in_the_engine(pair, assets, answer):
    state = {**valid_ledger_payload(), "trading_pair": pair, "base_asset": assets[0], "quote_asset": assets[1]}
    assert accepted(state, {**CONFIG, "trading_pair": pair}) == (answer, answer)


@pytest.mark.parametrize("claimed, price, managed", [
    pytest.param("1e999999", "150", "100", id="the product is too large"),
    pytest.param("1e999999", "1", "9e999999", id="the sum is too large"),
])
def test_a_missing_seed_value_has_to_be_one_that_can_be_calculated(claimed, price, managed):
    """Each number is allowed on its own. The engine calculates with them only when the seed value is not in the file."""
    state = {**valid_ledger_payload(), "initial_claimed_base_amount": claimed, "initial_reference_price": price,
             "initial_managed_quote": managed}

    assert accepted(state) == (False, False)
    assert accepted({**state, "seed_value_quote": "100"}) == (True, True)


def test_a_config_that_names_only_its_id_has_the_defaults_of_the_engine():
    of_the_defaults = valid_ledger_payload(connector_name="binance", trading_pair="ETH-USDT")
    assert accepted(of_the_defaults, {"id": "ctrl_a"}) == (True, True)
    assert accepted(valid_ledger_payload(), {"id": "ctrl_a"}) == (False, False)


WHOLE_FILES = pytest.mark.parametrize(
    "state", [json.loads(file_of_the_running_build("state.json")), running_build_ledger(), valid_ledger_payload()],
    ids=["written by the build of today", "the build of today", "the least"])


@WHOLE_FILES
def test_the_engine_accepts_a_whole_file(state):
    assert refusals(state)[0] is None


@WHOLE_FILES
def test_the_copy_accepts_a_whole_file(state):
    assert refusals(state)[1] is None


def test_the_engine_and_the_copy_accept_a_whole_file_with_a_rebate():
    # _progress keeps fees at zero and puts the rebate in native_fees.
    state = running_build_ledger(booked_fill_progress={
        "executor-1": {"base": "0.25", "quote": "37.5", "fees": "0", "native_fees": {"USDT": "-0.01", "XMR": "0.002"}},
    })
    assert accepted(state) == (True, True)


def test_the_constants_of_the_state_file_are_those_of_the_engine():
    assert ledger_contract.SUPPORTED_LEDGER_SCHEMA_VERSIONS == RangeInventoryLadderController.SUPPORTED_STATE_SCHEMA_VERSIONS
    assert CURRENT_LEDGER_SCHEMA_VERSION == RangeInventoryLadderController.STATE_SCHEMA_VERSION
    assert ledger_contract.STATE_MAX_FUTURE_SKEW_SECONDS == Decimal(
        str(RangeInventoryLadderController.STATE_MAX_FUTURE_SKEW_SECONDS))
    assert ledger_contract.ENGINE_IDENTITY_DEFAULTS == {
        name: RangeInventoryLadderConfig.model_fields[name].default for name in ledger_contract.ENGINE_IDENTITY_DEFAULTS}
    assert refusals({})[0] == f"Missing required state keys: {', '.join(sorted(ledger_contract.REQUIRED_LEDGER_KEYS))}"


def test_the_engine_checks_no_field_that_the_copy_does_not_know():
    """The files above are made from the fields that the copy knows. A field that a later engine checks as well would be
    missing in them, so this looks for its name in the engine's method."""
    def names_in(constant):
        if isinstance(constant, str):
            return {constant} if re.fullmatch(r"[a-z][a-z0-9_]*", constant) else set()
        parts = constant.co_consts if isinstance(constant, CodeType) else constant
        return set().union(*map(names_in, parts)) if isinstance(parts, (tuple, frozenset)) else set()

    known = {
        *ledger_contract.REQUIRED_LEDGER_KEYS, *OWNED, *AMOUNTS, *TIMES, *TOKENS, *EVENT_NUMBERS,
        "booked_fill_progress", "base", "quote", "fees", "native_fees",
        "reanchor_events", "pending_flow_record", "token", "purse_initialized",
        "tracked_fill_executor_ids", "migrated_from_schema_version",  # the engine replaces these two, it does not refuse them
        "default",  # an argument of _safe_decimal
    }
    found = names_in(RangeInventoryLadderController._validate_loaded_state.__code__)

    assert {"schema_version", "flow_arm_ts", "purse_initialized"} <= found  # the search itself works
    assert found - known == set()


def test_the_constants_of_the_purse_journal_are_those_of_the_engine():
    assert purse_contract.PURSE_SCHEMA_VERSION == purse_ledger.PURSE_SCHEMA_VERSION
    for name in ("OPENING_BASIS_QUALITIES", "FLOW_KINDS", "FLOW_CONFIRMATIONS", "REANCHOR_CLASSIFICATIONS",
                 "EPOCH_OPENING_KINDS", "KNOWN_KINDS"):
        assert set(getattr(purse_contract, name)) == set(getattr(purse_ledger, name)), name
    assert purse_contract.PURSE_MONEY_FIELDS == purse_ledger._MONEY_FIELDS
