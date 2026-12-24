"""Refuse to start against a hummingbot core that lacks what this API reads.

This API runs on the owner's fork of the engine, which carries the NonKYC connector.
The upstream package from PyPI has the same name and does not carry it, and an older
build of the fork may lack a field. Either one can end up in an image.

Nothing complains when that happens. ``_persist_executor_completed`` reads the executor's
figures inside a broad ``except Exception`` that logs at DEBUG and substitutes zeros, so a
missing attribute does not fail — it books every executor's pnl, fees, filled amount and
volume as 0 and says nothing. The order recorder reads the exchange's ids with a default,
and the connector service starts a task only if the connector has it. A whole deployment
of silently wrong records is a worse outcome than not booting, so this check turns that
into a startup error naming the field.

What belongs here: everything this API reads off the core to get a NonKYC connector running,
to watch and record its orders, fills and fees, to show its balances, and to finish and
record an executor, wherever the reader logs a failure and carries on. A read that fails the
one request that makes it, before an order exists, needs no entry: the caller sees it.

Drop a name from here once nothing in this API reads it any more.
"""
import dis
import inspect
from typing import List, Tuple

_NONKYC_CONNECTOR = "hummingbot.connector.exchange.nonkyc.nonkyc_exchange:NonkycExchange"
_EVENTS = "hummingbot.core.event.events"
_TRADE_FEE = "hummingbot.core.data_type.trade_fee"
_ORDERS = "hummingbot.core.data_type.in_flight_order"
_EXECUTOR_INFO = "hummingbot.strategy_v2.models.executors_info:ExecutorInfo"
_EXECUTOR = "hummingbot.strategy_v2.executors.executor_base:ExecutorBase"
_EXECUTOR_CONFIG = "hummingbot.strategy_v2.executors.data_types:ExecutorConfigBase"
_EXECUTOR_MODELS = "hummingbot.strategy_v2.models.executors"

# (import path, attribute, what it is for) — each one something this API reads off the
# core and would miss silently.
REQUIRED_CORE_SURFACE: List[Tuple[str, str, str]] = [
    # UnifiedConnectorService._create_and_initialize_trading_connector awaits these before it
    # loads the stored orders. The start-up logs a failure and goes on without the account, so
    # nobody would watch its orders. _update_balances, below, is awaited here as well.
    (_NONKYC_CONNECTOR, "_initialize_trading_pair_symbol_map", "lets the connector initialize: the exchange's pairs"),
    (_NONKYC_CONNECTOR, "_update_trading_rules", "lets the connector initialize: the trading rules"),
    # OrdersRecorder.start and stop. Without the first the connector does not initialize;
    # without the second the old recorder stays, and a connector with new keys gets none.
    (_NONKYC_CONNECTOR, "add_listener", "connects the order recorder to the connector"),
    (_NONKYC_CONNECTOR, "remove_listener", "disconnects the order recorder from the connector"),
    # UnifiedConnectorService._start_connector_network starts each of these only if the
    # connector has it.
    (_NONKYC_CONNECTOR, "_trading_rules_polling_loop", "keeps the trading rules current"),
    (_NONKYC_CONNECTOR, "_trading_fees_polling_loop", "keeps the trading fees current"),
    (_NONKYC_CONNECTOR, "_create_user_stream_tracker_task", "receives fills and order updates"),
    (_NONKYC_CONNECTOR, "_user_stream_event_listener", "turns the user stream into order events"),
    (_NONKYC_CONNECTOR, "_lost_orders_update_polling_loop", "keeps asking for orders whose state was lost"),
    # The API polls the orders itself, and reconciles them on startup only if the
    # connector can be asked (_supports_order_status_query).
    (_NONKYC_CONNECTOR, "in_flight_orders", "the open orders that are polled, stored and reconciled"),
    # _update_connector_state calls these two before it asks for the orders, and only logs a
    # failure, so without one of them no order would be polled again.
    (_NONKYC_CONNECTOR, "_set_current_timestamp", "gives the connector the time before it is polled"),
    (_NONKYC_CONNECTOR, "_update_balances", "refreshes the balances before the orders are polled"),
    (_NONKYC_CONNECTOR, "_update_order_status", "asks the exchange for the state of open orders"),
    (_NONKYC_CONNECTOR, "_request_order_status", "reconciles a stored order on startup"),
    (_NONKYC_CONNECTOR, "_is_order_not_found_during_status_update_error", "tells a gone order from a failed request"),
    # AccountTradingInterface passes an executor's orders on, and an executor only logs a
    # failure: it could then neither close its position nor withdraw an open order.
    (_NONKYC_CONNECTOR, "buy", "places a buy order"),
    (_NONKYC_CONNECTOR, "sell", "places a sell order"),
    (_NONKYC_CONNECTOR, "cancel", "withdraws an open order"),
    # AccountsService shows an account whose balances it could not read as an empty one.
    (_NONKYC_CONNECTOR, "get_all_balances", "the balances of an account"),
    (_NONKYC_CONNECTOR, "get_available_balance", "the part of a balance that is not in orders"),
    # An order as the connector tracks it: loaded from the database, written back and listed.
    # A failure is logged for the one order or connector, which is then left out.
    (f"{_ORDERS}:InFlightOrder", "client_order_id", "the client id of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "exchange_order_id", "the exchange's id of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "trading_pair", "the trading pair of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "trade_type", "the side of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "order_type", "the order type of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "amount", "the amount of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "price", "the price of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "creation_timestamp", "the time a tracked order was created"),
    (f"{_ORDERS}:InFlightOrder", "current_state", "the state of a tracked order"),
    (f"{_ORDERS}:InFlightOrder", "executed_amount_base", "the filled amount of a tracked order"),
    (f"{_ORDERS}:OrderUpdate", "new_state", "the state the exchange reports for a stored order"),
    # _map_order_state_to_status names every state at once, so without one of them no order's
    # state is written.
    *[(f"{_ORDERS}:OrderState", state, "a state an order is stored with") for state in (
        "PENDING_CREATE", "OPEN", "PENDING_CANCEL", "CANCELED", "PARTIALLY_FILLED", "FILLED", "FAILED",
        "PENDING_APPROVAL", "APPROVED", "CREATED", "COMPLETED",
    )],
    # OrdersRecorder subscribes to these when it is created, which is part of initializing
    # the connector.
    *[(f"{_EVENTS}:MarketEvent", event, "an event the order recorder subscribes to") for event in (
        "BuyOrderCreated", "SellOrderCreated", "OrderFilled", "OrderCancelled", "OrderFailure",
        "BuyOrderCompleted", "SellOrderCompleted",
    )],
    # OrdersRecorder: the fee of a fill. When the calculation and its fallback both fail, the
    # fill is stored with a fee of zero.
    (f"{_TRADE_FEE}:TradeFeeBase", "fee_amount_in_token", "the fee of a fill in the quote asset"),
    (f"{_TRADE_FEE}:TradeFeeBase", "percent", "the percentage part of a fee"),
    (f"{_TRADE_FEE}:TradeFeeBase", "flat_fees", "the fixed parts of a fee"),
    (f"{_TRADE_FEE}:TokenAmount", "token", "the asset a fixed fee is paid in"),
    (f"{_TRADE_FEE}:TokenAmount", "amount", "the amount of a fixed fee"),
    (_NONKYC_CONNECTOR, "_get_last_traded_price", "converts a fee that is paid in a third asset"),
    # OrdersRecorder: what one recorded fill consists of. Every handler logs an exception and
    # returns, so without one of these the fill is lost. exchange_trade_id is read with a
    # default, and without it two fills of one order can be taken for the same one.
    (f"{_EVENTS}:OrderFilledEvent", "exchange_trade_id", "the identity that records a fill exactly once"),
    (f"{_EVENTS}:OrderFilledEvent", "order_id", "the order a fill belongs to"),
    (f"{_EVENTS}:OrderFilledEvent", "trading_pair", "the trading pair of a fill"),
    (f"{_EVENTS}:OrderFilledEvent", "trade_type", "the side of a fill"),
    (f"{_EVENTS}:OrderFilledEvent", "timestamp", "the exchange time of a fill"),
    (f"{_EVENTS}:OrderFilledEvent", "amount", "the filled amount"),
    (f"{_EVENTS}:OrderFilledEvent", "price", "the price of a fill"),
    (f"{_EVENTS}:OrderFilledEvent", "trade_fee", "the fee of a fill"),
    # OrdersRecorder: what a new order is stored with. type and exchange_order_id are read
    # with a default, so an order would be stored without them.
    (f"{_EVENTS}:BuyOrderCreatedEvent", "order_id", "the client id of a new order"),
    (f"{_EVENTS}:BuyOrderCreatedEvent", "trading_pair", "the trading pair of a new order"),
    (f"{_EVENTS}:BuyOrderCreatedEvent", "type", "the order type of a new order"),
    (f"{_EVENTS}:BuyOrderCreatedEvent", "amount", "the amount of a new order"),
    (f"{_EVENTS}:BuyOrderCreatedEvent", "price", "the price of a new order"),
    (f"{_EVENTS}:BuyOrderCreatedEvent", "exchange_order_id", "the exchange's id of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "order_id", "the client id of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "trading_pair", "the trading pair of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "type", "the order type of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "amount", "the amount of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "price", "the price of a new order"),
    (f"{_EVENTS}:SellOrderCreatedEvent", "exchange_order_id", "the exchange's id of a new order"),
    # OrdersRecorder: the order that an end of life belongs to.
    (f"{_EVENTS}:BuyOrderCompletedEvent", "order_id", "the client id of a completed order"),
    (f"{_EVENTS}:BuyOrderCompletedEvent", "exchange_order_id", "the exchange's id of a completed order"),
    (f"{_EVENTS}:SellOrderCompletedEvent", "order_id", "the client id of a completed order"),
    (f"{_EVENTS}:SellOrderCompletedEvent", "exchange_order_id", "the exchange's id of a completed order"),
    (f"{_EVENTS}:OrderCancelledEvent", "order_id", "the client id of a cancelled order"),
    (f"{_EVENTS}:MarketOrderFailureEvent", "order_id", "the client id of a failed order"),
    # ExecutorService: the life of an executor. It runs before is_closed is read for the first
    # time, and the control loop logs a failure and finishes no executor at all.
    (_EXECUTOR, "start", "starts an executor"),
    (_EXECUTOR, "stop", "stops an executor when the API shuts down"),
    (_EXECUTOR, "early_stop", "stops an executor on request"),
    (_EXECUTOR, "is_closed", "tells that an executor has ended"),
    # ExecutorService._handle_executor_completion drops the executor from memory first, so
    # without one of these its last state is never written.
    (_EXECUTOR, "status", "the status an executor is stored with"),
    (_EXECUTOR, "close_type", "the way an executor ended"),
    (_EXECUTOR, "get_custom_info", "the last state an executor is stored with"),
    (f"{_EXECUTOR_MODELS}:CloseType", "POSITION_HOLD", "tells that an executor kept its position"),
    (f"{_EXECUTOR_MODELS}:CloseType", "FAILED", "tells that an executor failed"),
    # _json_default: without one of these the last state is stored without its orders.
    (f"{_EXECUTOR_MODELS}:TrackedOrder", "order_id", "the client id of an executor's order"),
    (f"{_EXECUTOR_MODELS}:TrackedOrder", "price", "the price of an executor's order"),
    (f"{_EXECUTOR_MODELS}:TrackedOrder", "executed_amount_base", "the filled amount of an executor's order"),
    (f"{_EXECUTOR_MODELS}:TrackedOrder", "executed_amount_quote", "the filled value of an executor's order"),
    # Read with a default: the executor would be filed under the controller "main".
    (_EXECUTOR_CONFIG, "controller_id", "the controller an executor belongs to"),
    # ExecutorService._persist_executor_completed: replaced by zeros when one is missing.
    (_EXECUTOR, "executor_info", "gives an executor's figures"),
    (_EXECUTOR_INFO, "net_pnl_quote", "an executor's pnl"),
    (_EXECUTOR_INFO, "net_pnl_pct", "an executor's pnl in percent"),
    (_EXECUTOR_INFO, "cum_fees_quote", "an executor's fees"),
    (_EXECUTOR_INFO, "filled_amount_quote", "an executor's traded volume"),
    # ExecutorService._aggregate_position_hold: taken as zero when one is missing.
    (_EXECUTOR, "filled_amount_quote", "the traded amount of a held position"),
    (_EXECUTOR, "cum_fees_quote", "the fees of a held position"),
]


def _resolve(path: str):
    module_path, _, name = path.partition(":")
    module = __import__(module_path, fromlist=[name])
    return getattr(module, name)


def _set_by_constructor(owner, attribute: str) -> bool:
    """Whether a constructor of the class stores the attribute (``self.close_type = ...``)."""
    constructors = [vars(base).get("__init__") for base in getattr(owner, "__mro__", ())]
    return any(
        step.opname == "STORE_ATTR" and step.argval == attribute
        for constructor in constructors if inspect.isfunction(constructor)
        for step in dis.get_instructions(constructor)
    )


def _carries(owner, attribute: str) -> bool:
    fields = getattr(owner, "model_fields", None)
    if fields is not None:
        return attribute in fields
    # A dataclass field without a default is not an attribute of the class, and neither is
    # what only the constructor sets.
    return (
        hasattr(owner, attribute)
        or attribute in getattr(owner, "__dataclass_fields__", {})
        or _set_by_constructor(owner, attribute)
    )


def require_core_surface() -> None:
    """Raise if the installed hummingbot is missing anything this API reads."""
    missing = []
    for path, attribute, purpose in REQUIRED_CORE_SURFACE:
        try:
            owner = _resolve(path)
        except (ImportError, AttributeError) as e:
            problem = f"  - {path} could not be imported ({e})"
            if problem not in missing:
                missing.append(problem)
            continue
        if not _carries(owner, attribute):
            missing.append(f"  - {path}.{attribute} — {purpose}")

    if missing:
        import hummingbot

        raise RuntimeError(
            "The installed hummingbot core is older than this API requires. Missing:\n"
            + "\n".join(missing)
            + f"\n\nInstalled hummingbot: {getattr(hummingbot, '__version__', 'unknown')}. "
            "Install a core that carries these fields (see pyproject.toml) and rebuild. "
            "Starting anyway would record fills, fees, pnl and volume wrongly or not at all."
        )
