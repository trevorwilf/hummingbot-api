"""
What this API has to know about the connectors for US exchanges, which only ask over HTTPS.

Plain names, no import from the bot: the engine this API runs with may be older than the connectors.
"""

# These exchanges publish the best bid and ask and nothing below them. The connector fills its order book with one
# level per side and a placeholder amount, so a price or a volume worked out from that book would be invented.
BEST_PRICES_ONLY = frozenset({"robinhood", "webull"})

# Orders on these exchanges are placed by a bot, never by the process of this API.
ORDERS_ONLY_FROM_BOTS = frozenset({"robinhood", "webull", "crypto_com"})
