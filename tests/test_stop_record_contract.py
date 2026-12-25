"""What the retirement reads from the engine, compared with the engine that is installed (API-3.2).

The API has the names of the engine's stop record written down (``services/stop_record_contract.py``), from
``upgrade/ENGINE_REFERENCE.md``. If the engine called one of them otherwise or gave it another type, no stop would ever be
verified. So the engine's own classes make the replies here, and the retirement's own functions read them. What each value means
for a retirement is tested in ``test_proven_stop.py``.
"""
import json

from hummingbot.connector.exchange.nonkyc import nonkyc_constants
from hummingbot.connector.exchange.nonkyc.nonkyc_exchange import NonkycExchange
from hummingbot.core.data_type.in_flight_order import OrderState
from hummingbot.remote_iface.messages import StatusCommandMessage
from hummingbot.remote_iface.mqtt import StatusAfterStopResponse

from services.bots_orchestrator import BotsOrchestrator
from services.open_orders_source import NONKYC_CLOSED_STATES, NONKYC_ORDERS_PATH
from services.stop_record_contract import stop_record

# Every field differs from its default in the engine, so one that the engine does not know cannot go unnoticed.
RECORD = {
    "stop_complete": True,
    "bot_run_id": "run-1",
    "cancel_failures": [{"connector": "nonkyc", "order_id": "HBOT-1", "reason": "not confirmed"}],
    "in_flight_orders": [{"connector": "nonkyc", "order_id": "HBOT-1"}],
    "errors": ["booking: no price"],
    "bookings": {"ladder": {
        "result": "failed", "reason": "no price", "unavailable_fees": ["executor-1"],
        "unresolved_orders": [{
            "connector": "nonkyc", "order_id": "HBOT-1", "executor_id": "executor-1", "filled_base": "1", "filled_quote": "2",
            "trade_ids": ["trade-1"]}]}},
}


def over_the_wire(reply):
    return json.loads(json.dumps(reply.model_dump()))


def test_the_reply_after_a_stop_has_the_record_that_the_retirement_reads():
    """The engine leaves out a field that it does not know, and refuses one of another type."""
    reply = over_the_wire(StatusAfterStopResponse(status=400, msg="No strategy is currently running!", **RECORD))

    assert BotsOrchestrator._no_strategy_runs(reply)
    assert stop_record(reply) == RECORD


def test_the_reply_before_a_stop_has_no_record():
    """The engine answers with the plain class then, which drops the fields. A bot of an older build does so after a stop too."""
    assert stop_record(over_the_wire(StatusCommandMessage.Response(status=200, msg="", **RECORD))) is None


def test_the_connector_can_be_asked_for_open_orders():
    assert NONKYC_ORDERS_PATH in [limit.limit_id for limit in nonkyc_constants.RATE_LIMITS]
    for name in ("_api_get", "exchange_symbol_associated_to_pair", "client_order_id_prefix"):
        assert hasattr(NonkycExchange, name)


def test_no_order_that_can_still_trade_is_taken_for_a_closed_one():
    """That would be a false zero. The connector knows the states of the exchange, in several spellings."""
    of_the_engine = {name: state for name, state in nonkyc_constants.ORDER_STATE.items() if name.lower() in NONKYC_CLOSED_STATES}

    assert {"filled", "cancelled", "expired"} <= {name.lower() for name in of_the_engine}
    assert set(of_the_engine.values()) <= {OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED, OrderState.COMPLETED}
