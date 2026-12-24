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

Drop a name from here once nothing in this API reads it any more.
"""
from typing import List, Tuple

_NONKYC_CONNECTOR = "hummingbot.connector.exchange.nonkyc.nonkyc_exchange:NonkycExchange"
_EVENTS = "hummingbot.core.event.events"
_EXECUTOR_INFO = "hummingbot.strategy_v2.models.executors_info:ExecutorInfo"
_EXECUTOR = "hummingbot.strategy_v2.executors.executor_base:ExecutorBase"

# (import path, attribute, what it is for) — each one something this API reads off the
# core and would miss silently.
REQUIRED_CORE_SURFACE: List[Tuple[str, str, str]] = [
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


def _carries(owner, attribute: str) -> bool:
    fields = getattr(owner, "model_fields", None)
    if fields is not None:
        return attribute in fields
    # A dataclass field without a default is not an attribute of the class.
    return hasattr(owner, attribute) or attribute in getattr(owner, "__dataclass_fields__", {})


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
