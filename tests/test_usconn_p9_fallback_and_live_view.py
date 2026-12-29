"""The last prices a holding on robinhood, webull or crypto_com may fall back to, and the live view of an order book.

The engine may not have these connectors, so the connectors here are fakes. The pricing of holdings, the ticker pool, the
manager of the live view and the order book are the real ones. Amounts and prices are made up.
"""
import asyncio
from decimal import Decimal

import pytest
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_row import OrderBookRow

from services.accounts_service import AccountsService
from services.market_data_service import MarketDataService
from services.ticker_sources import PUBLISHED_PRICE_MAX_AGE as LIMIT, Ticker
from services.websocket_manager import WebSocketManager

PAIR = "BTC-USD"
OTHER_PAIR = "ETH-USD"
OWN_PRICES_ONLY = ["robinhood", "webull", "crypto_com"]
NOW = 1613580712.0


class Clock:
    """Time passes on both clocks of the machine. A correction moves only the one that tells the date."""

    now = NOW
    correction = 0.0

    def time(self):
        return self.now + self.correction

    def monotonic(self):
        return self.now - NOW + 1000.0


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr("services.accounts_service.time", clock)
    monkeypatch.setattr("services.market_data_service.time", clock)
    return clock


# ==================== Last prices of a fallback ====================

class FakeConnector:
    """Holds 2 of each token. It gives the prices it is told and fails for every other pair, like a lookup that failed."""

    def __init__(self, prices=None, tokens=("BTC",)):
        self.prices = prices or {}
        self.tokens = tokens
        self.asked = []
        self.batches = []
        self.ages = {}
        self.before_answer = {}  # pair: what happens before the connector answers for it

    async def _update_balances(self):
        pass

    def get_all_balances(self):
        return {token: Decimal("2") for token in self.tokens}

    def get_available_balance(self, token):
        return Decimal("2")

    async def _get_last_traded_price(self, trading_pair):
        self.asked.append(trading_pair)
        if trading_pair in self.before_answer:
            await self.before_answer[trading_pair]()
        return self.prices[trading_pair]

    async def get_fresh_mid_prices(self, trading_pairs):
        self.batches.append(list(trading_pairs))
        self.asked.extend(trading_pairs)
        quotes = {}
        for pair in trading_pairs:
            if pair in self.before_answer:
                await self.before_answer[pair]()
            if pair in self.prices:
                price = self.prices[pair]
                quotes[pair] = (Decimal(str(price)) if price is not None else None, self.ages.get(pair, 0.0))
        return quotes


@pytest.fixture
def service():
    service = AccountsService.__new__(AccountsService)
    service._market_data_service = MarketDataService(connector_service=None)
    service.default_quote = "USDT"
    service._last_known_prices = {}
    return service


async def prices_of(service, connector_name, connector):
    holdings = await service._get_connector_tokens_info(connector, connector_name)
    assert all(holding["value"] == holding["price"] * 2 for holding in holdings)
    return {holding["token"]: holding["price"] for holding in holdings}


@pytest.mark.parametrize("seconds_ago", [3600, 0])
@pytest.mark.asyncio
async def test_the_case_of_the_finding(service, clock, seconds_ago):
    """robinhood gave a price of BTC-USD. The ticker of crypto_com expires, its lookup fails: that price is not taken."""
    robinhood, crypto_com = FakeConnector({PAIR: 50000.0}), FakeConnector()
    service._market_data_service._tickers["crypto_com"] = {
        PAIR: Ticker(price=Decimal("60000"), timestamp=NOW, max_age=LIMIT)}
    assert await prices_of(service, "crypto_com", crypto_com) == {"BTC": 60000.0}
    assert crypto_com.asked == []  # priced from its ticker

    clock.now = NOW + 3600 - seconds_ago
    assert await prices_of(service, "robinhood", robinhood) == {"BTC": 50000.0}

    clock.now = NOW + 3600
    assert await prices_of(service, "crypto_com", crypto_com) == {"BTC": 0.0}
    assert crypto_com.asked == [PAIR]


@pytest.mark.parametrize("giver, asker", [
    (giver, asker) for giver in [*OWN_PRICES_ONLY, "kraken"] for asker in [*OWN_PRICES_ONLY, "kraken"] if giver != asker])
@pytest.mark.asyncio
async def test_a_price_does_not_pass_from_one_connector_to_another(service, giver, asker):
    """Also a fresh one, and in both directions: from kraken to these connectors and from them to kraken."""
    assert await prices_of(service, giver, FakeConnector({PAIR: 50000.0})) == {"BTC": 50000.0}
    assert await prices_of(service, asker, FakeConnector()) == {"BTC": 0.0}


@pytest.mark.asyncio
async def test_two_connectors_keep_their_prices_of_one_pair_apart(service):
    connectors = {"kraken": FakeConnector({PAIR: 50000.0}), "crypto_com": FakeConnector({PAIR: 60000.0}),
                  "robinhood": FakeConnector({PAIR: 70000.0})}
    for name, connector in connectors.items():
        await prices_of(service, name, connector)
        connector.prices = {}
    assert {name: await prices_of(service, name, connector) for name, connector in connectors.items()} == {
        "kraken": {"BTC": 50000.0}, "crypto_com": {"BTC": 60000.0}, "robinhood": {"BTC": 70000.0}}


@pytest.mark.parametrize("passed, correction, is_used", [
    (0, 0, True),
    (LIMIT, 0, True),
    (LIMIT + 1, 0, False),
    (3600, 0, False),
    (0, -LIMIT, True),  # a clock that was corrected a little
    (0, -LIMIT - 1, False),  # a clock that was set back this far says nothing about the age
    (LIMIT + 1, -2, False),  # by the date the price is young, but more time than the limit has passed
    (3600, -3600, False),
])
@pytest.mark.parametrize("connector_name", OWN_PRICES_ONLY)
@pytest.mark.asyncio
async def test_a_last_price_of_the_same_connector_is_used_up_to_the_limit(
        service, clock, connector_name, passed, correction, is_used):
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, connector_name, connector)

    connector.prices = {}
    clock.now += passed
    clock.correction = correction

    assert await prices_of(service, connector_name, connector) == {"BTC": 50000.0 if is_used else 0.0}
    assert connector.asked == [PAIR, PAIR]  # the connector is always asked first


@pytest.mark.parametrize("connector_name", OWN_PRICES_ONLY)
@pytest.mark.asyncio
async def test_a_correction_of_the_clock_does_not_bring_an_expired_price_back(service, clock, connector_name):
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, connector_name, connector)
    connector.prices = {}

    clock.now += LIMIT + 1
    assert await prices_of(service, connector_name, connector) == {"BTC": 0.0}

    clock.correction = -2  # by the date the price is within the limit again
    assert await prices_of(service, connector_name, connector) == {"BTC": 0.0}


@pytest.mark.asyncio
async def test_a_price_is_too_old_by_the_date_alone(service, clock):
    """The other clock may stand still while the machine sleeps."""
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, "webull", connector)

    connector.prices = {}
    clock.correction = LIMIT + 1

    assert await prices_of(service, "webull", connector) == {"BTC": 0.0}


@pytest.mark.parametrize("connector_name", OWN_PRICES_ONLY)
@pytest.mark.asyncio
async def test_a_price_that_expired_during_a_sleep_does_not_come_back_with_a_correction(service, clock, connector_name):
    """The machine slept: 16 seconds have passed by the date, one by the other clock. Then the date is set back by two."""
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, connector_name, connector)
    connector.prices = {}

    clock.now += 1
    clock.correction = LIMIT
    assert await prices_of(service, connector_name, connector) == {"BTC": 0.0}

    clock.correction = LIMIT - 2  # within the limit by both clocks
    assert await prices_of(service, connector_name, connector) == {"BTC": 0.0}

    connector.prices = {PAIR: 51000.0}  # a new answer is kept and used as ever
    await prices_of(service, connector_name, connector)
    connector.prices = {}
    assert await prices_of(service, connector_name, connector) == {"BTC": 51000.0}


@pytest.mark.parametrize("is_hanging", [True, False])
@pytest.mark.parametrize("seconds, expected", [(1, 50000.0), (3, 0)])
@pytest.mark.asyncio
async def test_the_age_counts_when_the_lookup_has_failed_not_when_it_began(service, clock, is_hanging, seconds, expected):
    """Both ways to fail: the lookup runs into the timeout, or it ends with an error."""
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, "crypto_com", connector)
    connector.prices = {}
    clock.now += LIMIT - 2  # within the limit when the next lookup begins

    async def the_lookup_takes_its_time():
        clock.now += seconds
        if is_hanging:
            await asyncio.Event().wait()  # never set
        raise OSError("lookup failed")

    connector.before_answer[PAIR] = the_lookup_takes_its_time

    assert await service._safe_get_last_traded_prices(connector, "crypto_com", [PAIR], timeout=0.05) == {PAIR: expected}


@pytest.mark.parametrize("no_price", [0.0, -1.0, float("nan"), float("inf"), Decimal("NaN"), None])
@pytest.mark.parametrize("connector_name", OWN_PRICES_ONLY)
@pytest.mark.asyncio
async def test_an_answer_that_is_no_price_counts_as_a_failed_lookup(service, clock, connector_name, no_price):
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, connector_name, connector)

    connector.prices = {PAIR: no_price}
    assert await prices_of(service, connector_name, connector) == {"BTC": 50000.0}

    clock.now += LIMIT + 1  # it was not kept either, and it did not make the last price younger
    assert await prices_of(service, connector_name, connector) == {"BTC": 0.0}


@pytest.mark.asyncio
async def test_an_answer_of_zero_from_another_exchange_is_taken_as_before(service):
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, "kraken", connector)

    connector.prices = {PAIR: 0.0}

    assert await prices_of(service, "kraken", connector) == {"BTC": 0.0}
    assert service._last_known_prices == {PAIR: 50000.0}


@pytest.mark.asyncio
async def test_a_newer_price_takes_the_place_of_the_older_and_has_its_own_age(service, clock):
    connector = FakeConnector({PAIR: 50000.0})
    await prices_of(service, "crypto_com", connector)
    clock.now = NOW + 10
    connector.prices = {PAIR: 51000.0}
    await prices_of(service, "crypto_com", connector)

    connector.prices = {}
    clock.now = NOW + 10 + LIMIT
    assert await prices_of(service, "crypto_com", connector) == {"BTC": 51000.0}
    clock.now += 1  # using the price did not make it younger
    assert await prices_of(service, "crypto_com", connector) == {"BTC": 0.0}


@pytest.mark.asyncio
async def test_the_age_counts_from_the_answer_for_the_pair_not_from_the_slowest_one(service, clock):
    connector = FakeConnector({PAIR: 50000.0, OTHER_PAIR: 3000.0}, tokens=("BTC", "ETH"))

    async def ten_seconds_pass():
        clock.now += 10

    connector.ages[PAIR] = 10.0  # the first quote is ten seconds old when the batch arrives
    connector.before_answer[OTHER_PAIR] = ten_seconds_pass
    assert await prices_of(service, "robinhood", connector) == {"BTC": 50000.0, "ETH": 3000.0}
    assert connector.batches == [[PAIR, OTHER_PAIR]]

    connector.prices, connector.before_answer = {}, {}
    clock.now = NOW + LIMIT + 1
    assert await prices_of(service, "robinhood", connector) == {"BTC": 0.0, "ETH": 3000.0}


@pytest.mark.parametrize("connector_name, expected", [
    ("robinhood", 50000.0),
    ("crypto_com", 50000.0),
    ("kraken", 0),  # as before: it keeps a price only when all pairs were answered in time
])
@pytest.mark.asyncio
async def test_a_pair_that_hangs_does_not_cost_the_price_another_pair_just_got(service, connector_name, expected):
    connector = FakeConnector({PAIR: 50000.0})
    if connector_name in OWN_PRICES_ONLY:
        # The engine can return a partial batch. A subsequent timeout returns no batch at all.
        partial = await service._safe_get_last_traded_prices(connector, connector_name, [PAIR, OTHER_PAIR])
        assert partial == {PAIR: 50000.0, OTHER_PAIR: 0}
        assert connector.batches == [[PAIR, OTHER_PAIR]]
        connector.prices[PAIR] = 51000.0
    connector.before_answer[OTHER_PAIR] = asyncio.Event().wait  # never set

    prices = await service._safe_get_last_traded_prices(connector, connector_name, [PAIR, OTHER_PAIR], timeout=0.05)

    assert prices == {PAIR: expected, OTHER_PAIR: 0}
    if connector_name in OWN_PRICES_ONLY:
        assert connector.batches == [[PAIR, OTHER_PAIR], [PAIR, OTHER_PAIR]]


@pytest.mark.parametrize("giver, asker, pair", [
    ("kraken", "kraken", "BTC-USD"),
    ("kraken", "dydx_v4_perpetual", "BTC-USD"),
    ("nonkyc", "nonkyc", "BTC-USDT"),
    ("nonkyc", "mexc", "BTC-USDT"),
])
@pytest.mark.parametrize("seconds", [0, 3600, -3600])
@pytest.mark.asyncio
async def test_the_fallback_of_every_other_exchange_works_as_before(service, clock, giver, asker, pair, seconds):
    """One price per pair for all of them, whatever its age."""
    await prices_of(service, giver, FakeConnector({pair: 50000.0}))
    assert service._last_known_prices == {pair: 50000.0}

    clock.now += seconds

    assert await prices_of(service, asker, FakeConnector()) == {"BTC": 50000.0}


# ==================== Live view of the order book ====================

class FakeMarketData:
    """Notes what it is asked. Its book is one of the engine, with two levels on each side."""

    def __init__(self):
        self.calls = []
        self.book = OrderBook()
        self.book.apply_snapshot(
            [OrderBookRow(100.0, 2.0, 1), OrderBookRow(99.0, 5.0, 1)],
            [OrderBookRow(101.0, 2.0, 1), OrderBookRow(102.0, 5.0, 1)],
            1,
        )

    async def initialize_order_book(self, connector_name, trading_pair):
        if not isinstance(connector_name, str):
            raise TypeError("made up: this is no name")
        self.calls.append(("initialize_order_book", connector_name, trading_pair))
        return True

    async def get_candles_feed(self, config):
        self.calls.append(("get_candles_feed", config.connector, config.trading_pair))

    def get_order_book(self, connector_name, trading_pair):
        self.calls.append(("get_order_book", connector_name, trading_pair))
        return self.book


class FakeWebSocket:
    def __init__(self):
        self.frames = asyncio.Queue()

    async def send_json(self, message):
        self.frames.put_nowait(message)

    async def next_frame(self):
        return await asyncio.wait_for(self.frames.get(), timeout=10)


class LiveView:
    """One client that is connected to the real manager."""

    def __init__(self):
        self.market_data = FakeMarketData()
        self.manager = WebSocketManager(self.market_data)
        self.websocket = FakeWebSocket()

    async def subscribe(self, sub_type, connector, **changes):
        """Subscribe and return the answer. The manager pushes the first data a quarter of a second later."""
        await self.manager.handle_subscribe("conn-1", self.websocket, {
            "type": sub_type, "connector": connector, "trading_pair": PAIR, "update_interval": 0.25, "depth": 5, **changes})
        return self.websocket.frames.get_nowait()

    def subscriptions(self):
        return {conn_id: list(subs) for conn_id, subs in self.manager._connections.items()}


def refusal(connector_name):
    return {"type": "error",
            "message": f"The exchange '{connector_name}' gives best prices only. It shows no order book depth to send."}


@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
@pytest.mark.asyncio
async def test_an_order_book_subscription_is_refused_where_there_are_best_prices_only(connector_name):
    view = LiveView()

    assert await view.subscribe("order_book", connector_name) == refusal(connector_name)

    assert view.market_data.calls == []  # nothing was initialized
    assert view.subscriptions() == {}
    assert view.websocket.frames.empty()  # one answer, and not "subscribed" as well


@pytest.mark.parametrize("connector_name", ["kraken", "crypto_com"])
@pytest.mark.asyncio
async def test_an_order_book_subscription_works_as_before_where_there_is_depth(connector_name):
    view = LiveView()
    sub_id = f"order_book_{connector_name}_{PAIR}"

    assert await view.subscribe("order_book", connector_name) == {"type": "subscribed", "subscription_id": sub_id}
    assert view.market_data.calls == [("initialize_order_book", connector_name, PAIR)]
    assert view.subscriptions() == {"conn-1": [sub_id]}

    frame = await view.websocket.next_frame()
    view.manager.shutdown()
    assert (frame["type"], frame["subscription_id"]) == ("order_book", sub_id)
    assert frame["data"] == {"bids": [[100.0, 2.0], [99.0, 5.0]], "asks": [[101.0, 2.0], [102.0, 5.0]]}


@pytest.mark.parametrize("connector_name, sub_type, sub_id, calls", [
    ("kraken", "trades", "trades_{}_BTC-USD", ["initialize_order_book", "get_order_book"]),
    ("robinhood", "candles", "candles_{}_BTC-USD_1m", ["get_candles_feed"]),
    ("webull", "candles", "candles_{}_BTC-USD_1m", ["get_candles_feed"]),
])
@pytest.mark.asyncio
async def test_another_subscription_type_is_not_refused_by_this_rule(connector_name, sub_type, sub_id, calls):
    view = LiveView()

    answer = await view.subscribe(sub_type, connector_name)

    assert answer == {"type": "subscribed", "subscription_id": sub_id.format(connector_name)}
    assert view.market_data.calls == [(call, connector_name, PAIR) for call in calls]
    view.manager.shutdown()


@pytest.mark.asyncio
async def test_a_refusal_leaves_the_other_subscriptions_of_the_client_alone():
    view = LiveView()
    await view.subscribe("order_book", "kraken")

    assert await view.subscribe("order_book", "webull") == refusal("webull")

    assert view.subscriptions() == {"conn-1": [f"order_book_kraken_{PAIR}"]}
    assert (await view.websocket.next_frame())["subscription_id"] == f"order_book_kraken_{PAIR}"
    view.manager.shutdown()


@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
@pytest.mark.parametrize("interval", [None, "fast"])
@pytest.mark.asyncio
async def test_an_interval_that_is_no_number_does_not_keep_the_refusal_away(connector_name, interval):
    """Reading such an interval raises, which ends the connection and all its subscriptions."""
    view = LiveView()
    await view.subscribe("order_book", "kraken")
    view.market_data.calls.clear()

    assert await view.subscribe("order_book", connector_name, update_interval=interval) == refusal(connector_name)

    assert view.market_data.calls == []
    assert view.subscriptions() == {"conn-1": [f"order_book_kraken_{PAIR}"]}
    view.manager.shutdown()


@pytest.mark.asyncio
async def test_a_subscription_without_a_pair_gets_the_same_answer_as_before():
    answer = await LiveView().subscribe("order_book", "webull", trading_pair=None)
    assert answer == {"type": "error", "message": "connector and trading_pair are required"}


@pytest.mark.asyncio
async def test_what_is_no_name_is_still_answered_and_does_not_end_the_connection():
    """A client can send a list as the connector. Looking that up in the set of names would raise."""
    answer = await LiveView().subscribe("order_book", ["webull"])
    assert answer == {"type": "error", "message": "Failed to start feed: made up: this is no name"}
