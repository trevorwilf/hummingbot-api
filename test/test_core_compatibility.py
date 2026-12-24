"""A core that lacks what this API reads must stop the boot, not quietly zero the books.

The upstream package and the owner's fork share the name ``hummingbot``, and only the fork
carries the NonKYC connector, so a machine can very reasonably end up with the wrong core.
The read path in ``_persist_executor_completed`` wraps every figure in one broad
``except Exception`` that logs at DEBUG and substitutes ``Decimal("0")`` — so on an old
core the API does not fail, it books every executor's pnl, fees, filled amount and
volume as zero and never says why. That is the failure these tests exist to prevent.
"""
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import NamedTuple

import pytest

pytest.importorskip("hummingbot")

from utils import core_compatibility  # noqa: E402
from utils.core_compatibility import REQUIRED_CORE_SURFACE, require_core_surface  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]

CONNECTORS = "services/unified_connector_service.py"
RECORDER = "services/orders_recorder.py"
EXECUTORS = "services/executor_service.py"
TRADING = "services/trading_service.py"
ACCOUNTS = "services/accounts_service.py"
NEW_ORDER = {"order_id", "trading_pair", "type", "amount", "price", "exchange_order_id"}
PYDANTIC_MODELS = {"ExecutorInfo", "ExecutorConfigBase"}

# What this API reads off each class of the core, and the module that reads it. Written out
# and not taken from REQUIRED_CORE_SURFACE, so that a name which disappears there fails here.
READS = [
    ("NonkycExchange", CONNECTORS, {
        "_initialize_trading_pair_symbol_map", "_update_trading_rules",
        "_trading_rules_polling_loop", "_trading_fees_polling_loop", "_create_user_stream_tracker_task",
        "_user_stream_event_listener", "_lost_orders_update_polling_loop", "in_flight_orders",
        "_set_current_timestamp", "_update_balances", "_update_order_status", "_request_order_status",
        "_is_order_not_found_during_status_update_error",
    }),
    ("NonkycExchange", RECORDER, {"add_listener", "remove_listener", "_get_last_traded_price"}),
    ("NonkycExchange", TRADING, {"buy", "sell", "cancel"}),
    ("NonkycExchange", ACCOUNTS, {"get_all_balances", "get_available_balance"}),
    ("InFlightOrder", CONNECTORS, {
        "client_order_id", "exchange_order_id", "trading_pair", "trade_type", "order_type", "amount", "price",
        "creation_timestamp", "current_state", "executed_amount_base",
    }),
    ("OrderUpdate", CONNECTORS, {"new_state"}),
    ("OrderState", CONNECTORS, {
        "PENDING_CREATE", "OPEN", "PENDING_CANCEL", "CANCELED", "PARTIALLY_FILLED", "FILLED", "FAILED",
        "PENDING_APPROVAL", "APPROVED", "CREATED", "COMPLETED",
    }),
    ("MarketEvent", RECORDER, {
        "BuyOrderCreated", "SellOrderCreated", "OrderFilled", "OrderCancelled", "OrderFailure",
        "BuyOrderCompleted", "SellOrderCompleted",
    }),
    ("TradeFeeBase", RECORDER, {"fee_amount_in_token", "percent", "flat_fees"}),
    ("TokenAmount", RECORDER, {"token", "amount"}),
    ("OrderFilledEvent", RECORDER, {
        "exchange_trade_id", "order_id", "trading_pair", "trade_type", "timestamp", "amount", "price", "trade_fee",
    }),
    ("BuyOrderCreatedEvent", RECORDER, NEW_ORDER),
    ("SellOrderCreatedEvent", RECORDER, NEW_ORDER),
    ("BuyOrderCompletedEvent", RECORDER, {"order_id", "exchange_order_id"}),
    ("SellOrderCompletedEvent", RECORDER, {"order_id", "exchange_order_id"}),
    ("OrderCancelledEvent", RECORDER, {"order_id"}),
    ("MarketOrderFailureEvent", RECORDER, {"order_id"}),
    ("ExecutorBase", EXECUTORS, {
        "start", "stop", "early_stop", "is_closed", "status", "close_type", "get_custom_info",
        "executor_info", "filled_amount_quote", "cum_fees_quote",
    }),
    ("ExecutorInfo", EXECUTORS, {"net_pnl_quote", "net_pnl_pct", "cum_fees_quote", "filled_amount_quote"}),
    ("ExecutorConfigBase", EXECUTORS, {"controller_id"}),
    ("CloseType", EXECUTORS, {"POSITION_HOLD", "FAILED"}),
    ("TrackedOrder", EXECUTORS, {"order_id", "price", "executed_amount_base", "executed_amount_quote"}),
]
READ_FIELDS = sorted((class_name, field) for class_name, _, fields in READS for field in fields)


def test_the_installed_core_carries_everything_this_api_reads():
    """Guards the real dependency: fails if the environment resolves an old core."""
    require_core_surface()


def test_the_list_names_what_this_api_reads_and_nothing_else():
    """A name nobody reads any more would refuse a core that works."""
    assert sorted((path.partition(":")[2], attribute) for path, attribute, _ in REQUIRED_CORE_SURFACE) == READ_FIELDS
    for class_name, reader, fields in READS:
        source = (REPO_ROOT / reader).read_text(encoding="utf-8")
        for field in fields:
            assert re.search(rf"\b{field}\b", source), f"{reader} does not read {class_name}.{field}"


@pytest.mark.parametrize("class_name, field", READ_FIELDS)
def test_a_core_that_lacks_one_field_is_refused_by_its_name(monkeypatch, class_name, field):
    """The real list against a core that carries everything but this one field."""
    others = [name for owner, name in READ_FIELDS if owner == class_name and name != field]
    if class_name in PYDANTIC_MODELS:  # a pydantic model is asked for its fields
        lacking = SimpleNamespace(model_fields=dict.fromkeys(others))
    else:
        lacking = SimpleNamespace(**dict.fromkeys(others))
    resolve = core_compatibility._resolve
    monkeypatch.setattr(
        core_compatibility,
        "_resolve",
        lambda path: lacking if path.endswith(f":{class_name}") else resolve(path),
    )

    with pytest.raises(RuntimeError) as excinfo:
        require_core_surface()

    missing = [line for line in str(excinfo.value).splitlines() if line.startswith("  - ")]
    assert len(missing) == 1
    assert f":{class_name}.{field} " in missing[0]


def test_a_core_without_the_nonkyc_connector_is_refused(monkeypatch):
    """The upstream package from PyPI: same name, no NonKYC connector."""
    monkeypatch.setitem(sys.modules, "hummingbot.connector.exchange.nonkyc.nonkyc_exchange", None)

    with pytest.raises(RuntimeError) as excinfo:
        require_core_surface()

    message = str(excinfo.value)
    assert message.count("nonkyc_exchange:NonkycExchange could not be imported") == 1
    assert "OrderFilledEvent" not in message


def test_a_core_whose_fills_carry_no_exchange_trade_id_is_refused(monkeypatch):
    """Without that id a second fill of one order can be taken for the first."""

    class OldFill(NamedTuple):
        order_id: str
        trading_pair: str
        trade_type: object
        timestamp: float
        amount: float
        price: float
        trade_fee: object

    resolve = core_compatibility._resolve
    monkeypatch.setattr(
        core_compatibility,
        "_resolve",
        lambda path: OldFill if path.endswith(":OrderFilledEvent") else resolve(path),
    )

    with pytest.raises(RuntimeError) as excinfo:
        require_core_surface()

    missing = [line for line in str(excinfo.value).splitlines() if line.startswith("  - ")]
    assert len(missing) == 1
    assert "OrderFilledEvent.exchange_trade_id" in missing[0]


def test_a_missing_field_is_a_startup_error_naming_it(monkeypatch):
    """The whole point: loud, and specific enough to act on."""
    monkeypatch.setattr(
        "utils.core_compatibility.REQUIRED_CORE_SURFACE",
        [("hummingbot.strategy_v2.models.executors_info:ExecutorInfo", "not_a_field", "a field from the future")],
    )

    with pytest.raises(RuntimeError) as excinfo:
        require_core_surface()

    message = str(excinfo.value)
    assert "not_a_field" in message
    assert "older than this API requires" in message


def test_an_unimportable_target_is_reported_rather_than_raised_raw(monkeypatch):
    monkeypatch.setattr(
        "utils.core_compatibility.REQUIRED_CORE_SURFACE",
        [("hummingbot.strategy_v2.models.nope:Gone", "anything", "a module that is not there")],
    )

    with pytest.raises(RuntimeError) as excinfo:
        require_core_surface()

    assert "could not be imported" in str(excinfo.value)


def test_what_only_the_constructor_sets_is_found():
    """close_type exists on an executor and not on its class, and so do an order's fields."""

    class Base:
        def __init__(self, config):
            self.close_type = None
            self.read_only = config.not_mine

    class Executor(Base):
        def __init__(self, config):
            super().__init__(config)
            self.status = None

    assert core_compatibility._carries(Executor, "status")
    assert core_compatibility._carries(Executor, "close_type")  # set by the base class
    assert not core_compatibility._carries(Executor, "not_mine")  # read there, not set


def test_a_plain_class_is_checked_by_attribute_not_model_fields(monkeypatch):
    """ExecutorBase is not a pydantic model, so `model_fields` must not be assumed."""
    monkeypatch.setattr(
        "utils.core_compatibility._resolve",
        lambda path: SimpleNamespace(volume_traded_quote=property(lambda self: None)),
    )
    monkeypatch.setattr(
        "utils.core_compatibility.REQUIRED_CORE_SURFACE",
        [("anything:AtAll", "volume_traded_quote", "present as an attribute")],
    )

    require_core_surface()
