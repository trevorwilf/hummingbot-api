"""
What this API has to know about the connectors for US exchanges, which only ask over HTTPS.

Plain names, no import from the bot: the engine this API runs with may be older than the connectors.
"""
import asyncio
import math
from decimal import Decimal

from fastapi import HTTPException

from services.ticker_sources import PUBLISHED_PRICE_MAX_AGE

# These exchanges publish the best bid and ask and nothing below them. The connector fills its order book with one
# level per side and a placeholder amount, so a price or a volume worked out from that book would be invented.
BEST_PRICES_ONLY = frozenset({"robinhood", "webull"})

# Orders on these exchanges are placed by a bot, never by the process of this API.
ORDERS_ONLY_FROM_BOTS = frozenset({"robinhood", "webull", "crypto_com"})


async def fresh_mid_prices(connector, trading_pairs: list[str], timeout: float = 10) -> dict[str, tuple[Decimal, float]]:
    """Ask once for the requested pairs. An older engine or a failed request supplies no prices."""
    fetch = getattr(connector, "get_fresh_mid_prices", None)
    if not callable(fetch) or not trading_pairs:
        return {}
    pairs = list(dict.fromkeys(trading_pairs))
    try:
        quotes = await asyncio.wait_for(fetch(trading_pairs=pairs), timeout=timeout)
    except Exception:
        return {}
    if not isinstance(quotes, dict):
        return {}

    prices = {}
    for pair in pairs:
        quote = quotes.get(pair)
        if not isinstance(quote, tuple) or len(quote) != 2:
            continue
        price, age = quote
        # The API serializes prices as floats. Even a finite Decimal can overflow on conversion.
        if not isinstance(price, Decimal) or not price.is_finite() or not 0 < float(price) < math.inf:
            continue
        if isinstance(age, (int, float, Decimal)) and not isinstance(age, bool):
            if isinstance(age, Decimal) and not age.is_finite():
                continue
            if 0 <= age <= PUBLISHED_PRICE_MAX_AGE:
                prices[pair] = (price, float(age))
    return prices


def refuse_order_of_the_api(connector_name: str) -> None:
    """
    Refuse an order that the process of this API is about to place where only a bot may place one.

    Called before any connector is touched. Reading balances, rules and open orders is not refused.

    Raises:
        HTTPException: 400 if orders on this exchange are placed only by a bot
    """
    if connector_name in ORDERS_ONLY_FROM_BOTS:
        raise HTTPException(
            status_code=400,
            detail="Orders on this exchange are placed only by a bot of the stack, because an order is saved before it "
                   "is sent and the API process has no order store of its own.",
        )
