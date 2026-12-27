"""
What this API has to know about the connectors for US exchanges, which only ask over HTTPS.

Plain names, no import from the bot: the engine this API runs with may be older than the connectors.
"""
from fastapi import HTTPException

# These exchanges publish the best bid and ask and nothing below them. The connector fills its order book with one
# level per side and a placeholder amount, so a price or a volume worked out from that book would be invented.
BEST_PRICES_ONLY = frozenset({"robinhood", "webull"})

# Orders on these exchanges are placed by a bot, never by the process of this API.
ORDERS_ONLY_FROM_BOTS = frozenset({"robinhood", "webull", "crypto_com"})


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
