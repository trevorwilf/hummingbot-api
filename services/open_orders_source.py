"""Which orders of an account are open on the exchange, asked through the API's own connector (API-3.2).

Only reading. The connectors have no common call for this, so each exchange needs its own question here. One without a
question cannot be asked, and then nothing is confirmed.
"""
import re
from typing import Any, Dict, List, Optional

NONKYC_ORDERS_PATH = "/account/orders"
_NONKYC_PAGE_SIZE = 500


class OpenOrdersNotAskable(Exception):
    """There is no way to ask the exchange. The message says why; asking again does not help."""


def _may_be_of(order: Dict[str, Any], symbol: str) -> bool:
    """False only for an order that clearly names another pair. The answer may write a pair in another form than it was
    asked for ("XMR_USDT" for "XMR/USDT"), and an order whose market cannot be read counts for this pair."""
    assets = re.findall("[A-Z0-9]+", str((order.get("market") or {}).get("symbol")).upper())
    return len(assets) != 2 or "".join(assets) == re.sub("[^A-Z0-9]", "", symbol.upper())


async def _nonkyc_open_orders(connector, trading_pair: str) -> List[Optional[str]]:
    symbol = await connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
    received = {}
    while True:
        page = await connector._api_get(
            path_url=NONKYC_ORDERS_PATH,
            params={"symbol": symbol, "status": "active", "limit": str(_NONKYC_PAGE_SIZE), "skip": str(len(received))},
            is_auth_required=True,
        )
        if not isinstance(page, list):
            raise ValueError(f"The exchange answered with {type(page).__name__}, not with a list of orders")
        if not page:
            break
        new = {order.get("id") or order["_id"]: order for order in page}
        if received.keys() >= new.keys():
            raise ValueError("The exchange repeats its orders, so it is not known whether these are all")
        # Until a page is empty: the exchange may give fewer than it was asked for.
        received.update(new)
    return [order["userProvidedId"] for order in received.values() if _may_be_of(order, symbol)]


_QUESTIONS = {"nonkyc": _nonkyc_open_orders}


async def open_orders_on_exchange(connector: Any, connector_name: str, trading_pair: str) -> List[Optional[str]]:
    """The client id of every order that is open on the pair; None for one that was placed without an id.

    Raises:
        OpenOrdersNotAskable: there is no question for this exchange.
        Exception: the exchange did not answer, or not in a form that can be read. Never an empty list instead.
    """
    question = _QUESTIONS.get(connector_name)
    if question is None:
        raise OpenOrdersNotAskable(f"This API has no way to ask '{connector_name}' for its open orders")
    return await question(connector, trading_pair)
