"""Which orders of an account are open on the exchange, asked through the API's own connector (API-3.2).

Only reading. The connectors have no common call for this, so each exchange needs its own question here. One without a
question cannot be asked, and then nothing is confirmed.
"""
import asyncio
import re
from typing import Any, Dict, List, Optional

NONKYC_ORDERS_PATH = "/account/orders"
# The most orders that one answer has. There is no second page: ``skip`` is taken off inside ``limit``.
NONKYC_ORDERS_LIMIT = 3000
NONKYC_CLOSED_STATES = ("filled", "cancelled", "canceled", "expired", "rejected")


class OpenOrdersNotAskable(Exception):
    """There is no way to ask the exchange. The message says why; asking again does not help."""


def _may_be_of(order: Dict[str, Any], symbol: str) -> bool:
    """False only for an order that clearly names another pair. The answer may write a pair in another form than it was
    asked for ("XMR_USDT" for "XMR/USDT"), and an order whose market cannot be read counts for this pair."""
    market = order.get("market")
    named = order.get("symbol") or (market.get("symbol") if isinstance(market, dict) else market)
    assets = re.findall("[A-Z0-9]+", str(named).upper())
    return len(assets) != 2 or "".join(assets) == re.sub("[^A-Z0-9]", "", symbol.upper())


def _is_closed(order: Dict[str, Any]) -> bool:
    return str(order.get("status")).lower() in NONKYC_CLOSED_STATES


async def _nonkyc_orders(connector, symbol: str, status: str, answer_timeout: float) -> Dict[str, Dict[str, Any]]:
    """The account's newest orders on the pair, by the id that the exchange gave them.

    An answer with the same id twice is no answer, because the second one can stand in the place of an order that is
    missing. There is one exception: NonKYC lists some finished orders several times, word for word (one of the owner's
    account three times, seen on 2026-12-25, so no stop could be verified). In an answer that is not full, such a row has
    taken no place."""
    orders = await asyncio.wait_for(connector._api_get(
        path_url=NONKYC_ORDERS_PATH,
        params={"market": symbol, "status": status, "limit": str(NONKYC_ORDERS_LIMIT)},
        is_auth_required=True,
    ), timeout=answer_timeout)
    if not isinstance(orders, list):
        raise ValueError(f"The exchange answered with {type(orders).__name__}, not with a list of orders")
    by_id: Dict[str, Dict[str, Any]] = {}
    for order in orders:
        order_id = order.get("id") or order["_id"]
        if order_id in by_id and not (
                by_id[order_id] == order and _is_closed(order) and len(orders) < NONKYC_ORDERS_LIMIT):
            raise ValueError("The exchange listed two orders with the same id")
        by_id[order_id] = order
    return by_id


async def _nonkyc_open_orders(connector, trading_pair: str, answer_timeout: float) -> List[Optional[str]]:
    """Asks twice: for the orders that the exchange calls active, and for the newest ones in any state.

    The exchange knows "active", "filled", "cancelled" and "all" (its description of 2026-12-04, and tried on the owner's
    account on 2026-12-24). So an order that is filled in part has to be among the active ones. No such order was there
    to prove it, and therefore the second answer is looked through too. That one need not reach back to the first order
    of the account; the list of active orders has to be complete."""
    symbol = await asyncio.wait_for(
        connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair), timeout=answer_timeout)
    received = await _nonkyc_orders(connector, symbol, "active", answer_timeout)
    if len(received) >= NONKYC_ORDERS_LIMIT:
        raise ValueError("The exchange has as many active orders as fit into one answer, so there can be more")
    for order_id, order in (await _nonkyc_orders(connector, symbol, "all", answer_timeout)).items():
        if not _is_closed(order):
            received.setdefault(order_id, order)
    return [order["userProvidedId"] for order in received.values() if _may_be_of(order, symbol)]


_QUESTIONS = {"nonkyc": _nonkyc_open_orders}


async def open_orders_on_exchange(
    connector: Any, connector_name: str, trading_pair: str, answer_timeout: float
) -> List[Optional[str]]:
    """The client id of every order that is open on the pair; None for one that was placed without an id.

    ``answer_timeout`` is the longest wait for one answer, in seconds. A question can need several.

    Raises:
        OpenOrdersNotAskable: there is no question for this exchange.
        Exception: the exchange did not answer, or not in a form that can be read. Never an empty list instead.
    """
    question = _QUESTIONS.get(connector_name)
    if question is None:
        raise OpenOrdersNotAskable(f"This API has no way to ask '{connector_name}' for its open orders")
    return await question(connector, trading_pair, answer_timeout)
