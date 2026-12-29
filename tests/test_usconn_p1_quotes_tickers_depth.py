"""The exchanges robinhood, webull and crypto_com in this API: quote token, tickers, order book depth.

Nobody has called these exchanges yet and the engine may not have their connectors, so the connectors here are fakes.
The services, the router and the order book are the real ones. Amounts and prices are made up unless a name says
DOCUMENTATION EXAMPLE.
"""
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_row import OrderBookRow

from deps import get_market_data_service
from routers import market_data
from services.accounts_service import AccountsService
from services.market_data_service import MarketDataService
from services.polled_connectors import BEST_PRICES_ONLY, ORDERS_ONLY_FROM_BOTS
from services.ticker_sources import Ticker, TickerFetchError, TickerUnsupportedError, fetch_tickers

PAIR = "BTC-USD"
NOW = 1613580712.0  # where the clock below starts: shortly after the documented example was published


class Clock:
    now = NOW

    def time(self):
        return self.now


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    """The present, for the code that reads tickers and for the code that keeps and uses them."""
    clock = Clock()
    monkeypatch.setattr("services.ticker_sources.time", clock)
    monkeypatch.setattr("services.market_data_service.time", clock)
    return clock


# DOCUMENTATION EXAMPLE: the answer printed on the official page of public/get-tickers, read on 2026-12-26.
DOCUMENTED_TICKERS = {
    "id": "-1",
    "method": "public/get-tickers",
    "code": "0",
    "result": {
        "data": [
            {
                "h": "51790.00",
                "l": "47895.50",
                "a": "51174.500000",
                "i": "BTCUSD-PERP",
                "v": "879.5024",
                "vv": "26370000.12",
                "oi": "12345.12",
                "c": "0.03955106",
                "b": "51170.000000",
                "k": "51180.000000",
                "t": "1613580710768",
            }
        ]
    },
}


def published(seconds_ago):
    return str(int((NOW - seconds_ago) * 1000))


def spot_tickers(*rows):
    """A made-up answer in the documented form. A row that names no publication time was published one second ago."""
    data = [{"t": published(1), **row} for row in rows]
    return {"id": "-1", "method": "public/get-tickers", "code": "0", "result": {"data": data}}


def order_book(bids, asks):
    book = OrderBook()
    book.apply_snapshot(
        [OrderBookRow(price, amount, 1) for price, amount in bids],
        [OrderBookRow(price, amount, 1) for price, amount in asks],
        1,
    )
    return book


def deep_book():
    return order_book(bids=[(100.0, 2.0), (99.0, 5.0)], asks=[(101.0, 2.0), (102.0, 5.0)])


def best_prices_book():
    """What a connector with best prices only holds: one level per side, with the placeholder amount 1."""
    return order_book(bids=[(100.0, 1.0)], asks=[(101.0, 1.0)])


class FakeConnector:
    """Records what it is asked. It knows the last price of the pairs it is given and of no other."""

    def __init__(self, balances=None, last_prices=None, symbol_map=None, tickers=None, book=None):
        self.balances = balances or {}
        self.last_prices = last_prices or {}
        self.symbol_map = symbol_map or {}
        self.tickers = tickers
        self.order_book_tracker = SimpleNamespace(order_books={PAIR: book} if book else {})
        self.asked_pairs = []
        self.api_calls = []

    async def _update_balances(self):
        pass

    def get_all_balances(self):
        return self.balances

    def get_available_balance(self, token):
        return self.balances[token]

    async def get_fresh_mid_prices(self, trading_pairs):
        self.asked_pairs.extend(trading_pairs)
        return {pair: (Decimal(str(self.last_prices[pair])), 0.0) for pair in trading_pairs if pair in self.last_prices}

    async def trading_pair_symbol_map(self):
        self.api_calls.append("symbol map")
        return self.symbol_map

    async def _api_get(self, **kwargs):
        self.api_calls.append(kwargs)
        return self.tickers


class FakeConnectorService:
    """Every connector it has belongs to an account, so the background collection asks all of them."""

    _data_connectors = {}

    def __init__(self, **connectors):
        self.connectors = connectors
        self.handed_out = []

    def get_all_trading_connectors(self):
        return {"master_account": self.connectors}

    def is_known_connector(self, connector_name):
        return connector_name in self.connectors

    def get_best_connector_for_market(self, connector_name, account_name=None):
        self.handed_out.append(connector_name)
        return self.connectors[connector_name]


def market_data_service_for(**connectors):
    return MarketDataService(connector_service=FakeConnectorService(**connectors))


def accounts_service_for(market_data_service):
    """The real pricing of holdings, with the global quote token the API is installed with."""
    service = AccountsService.__new__(AccountsService)
    service._market_data_service = market_data_service
    service.default_quote = "USDT"
    service._last_known_prices = {}
    return service


def client_for(service):
    app = FastAPI()
    app.include_router(market_data.router)
    app.dependency_overrides[get_market_data_service] = lambda: service
    return TestClient(app)


# ==================== Names ====================

def test_the_two_lists_of_names():
    assert BEST_PRICES_ONLY == {"robinhood", "webull"}
    assert ORDERS_ONLY_FROM_BOTS == {"robinhood", "webull", "crypto_com"}
    assert isinstance(BEST_PRICES_ONLY, frozenset) and isinstance(ORDERS_ONLY_FROM_BOTS, frozenset)


# ==================== Quote token ====================

@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
@pytest.mark.asyncio
async def test_a_holding_is_priced_against_usd_by_its_own_connector(connector_name):
    """No tickers without a key, so the price comes from the trading connector. It has no pair with USDT to ask for."""
    connector = FakeConnector(balances={"BTC": Decimal("0.5")}, last_prices={PAIR: 60000.0})
    service = accounts_service_for(market_data_service_for(**{connector_name: connector}))

    holdings = await service._get_connector_tokens_info(connector, connector_name)

    assert connector.asked_pairs == [PAIR]
    assert [(h["token"], h["units"], h["price"], h["value"]) for h in holdings] == [("BTC", 0.5, 60000.0, 30000.0)]


@pytest.mark.asyncio
async def test_a_holding_on_crypto_com_is_priced_against_usd_from_its_tickers():
    connector = FakeConnector(
        balances={"BTC": Decimal("0.5")},
        symbol_map={"BTC_USD": PAIR},
        tickers=spot_tickers({"i": "BTC_USD", "b": "59990", "k": "60010", "a": "1"}),
    )
    pool = market_data_service_for(crypto_com=connector)
    await pool.fetch_connector_tickers("crypto_com")

    holdings = await accounts_service_for(pool)._get_connector_tokens_info(connector, "crypto_com")

    assert [(h["token"], h["price"], h["value"]) for h in holdings] == [("BTC", 60000.0, 30000.0)]
    assert connector.asked_pairs == []  # the tickers had the price, no request per holding


def test_the_quote_token_of_other_exchanges_is_unchanged():
    service = accounts_service_for(None)
    markets = {name: service.get_default_market("BTC", name) for name in ("kraken", "nonkyc", "mexc", "hyperliquid")}
    assert markets == {"kraken": "BTC-USD", "nonkyc": "BTC-USDT", "mexc": "BTC-USDT", "hyperliquid": "BTC-USDC"}


# ==================== Tickers ====================

@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
@pytest.mark.asyncio
async def test_the_ticker_question_is_refused_with_its_reason_and_without_a_request(connector_name):
    connector = FakeConnector(symbol_map={PAIR: PAIR}, tickers=spot_tickers())
    with pytest.raises(TickerUnsupportedError, match=f"'{connector_name}' needs a signed request for its prices"):
        await fetch_tickers(connector, connector_name, raise_on_error=True)
    assert connector.api_calls == []


@pytest.mark.parametrize("engine_has_it", [True, False])
@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
def test_the_ticker_route_answers_400_with_the_reason(connector_name, engine_has_it):
    """Also with an engine that is older than the connectors, where the name is not on the list of the engine."""
    service = market_data_service_for(**({connector_name: FakeConnector()} if engine_has_it else {}))
    response = client_for(service).get("/market-data/tickers", params={"connectors": connector_name})
    assert response.status_code == 400
    assert f"'{connector_name}' needs a signed request for its prices" in response.json()["detail"]
    assert service.connector_service.handed_out == []  # no keyless connector is made for a question it cannot answer


def test_the_ticker_route_still_answers_404_for_a_name_nobody_knows():
    client = client_for(market_data_service_for())
    for connectors in ("not_an_exchange", "robinhood,not_an_exchange"):
        response = client.get("/market-data/tickers", params={"connectors": connectors})
        assert response.status_code == 404
        assert "not_an_exchange" in response.json()["detail"] and "robinhood" not in response.json()["detail"]


def test_a_refused_ticker_question_does_not_take_the_other_exchanges_along():
    crypto_com = FakeConnector(symbol_map={"BTC_USD": PAIR}, tickers=spot_tickers({"i": "BTC_USD", "a": "60000"}))
    client = client_for(market_data_service_for(crypto_com=crypto_com))
    response = client.get("/market-data/tickers", params={"connectors": "webull,crypto_com"})
    assert response.status_code == 200
    assert response.json()["counts"] == {"crypto_com": 1}
    assert list(response.json()["errors"]) == ["webull"]


@pytest.mark.asyncio
async def test_crypto_com_reads_the_documentation_example():
    """DOCUMENTATION EXAMPLE. The documented row is a perpetual; the symbol map here lets it through on purpose."""
    connector = FakeConnector(symbol_map={"BTCUSD-PERP": PAIR}, tickers=DOCUMENTED_TICKERS)

    tickers = await fetch_tickers(connector, "crypto_com", raise_on_error=True)

    assert list(tickers) == [PAIR]
    assert tickers[PAIR].price == Decimal("51175")  # the middle of b and k, not the last trade a
    assert tickers[PAIR].base_volume is None and tickers[PAIR].quote_volume is None
    assert tickers[PAIR].timestamp == 1613580710.768  # when it was published (t), not when it was collected
    assert connector.api_calls == ["symbol map", {"path_url": "public/get-tickers", "is_auth_required": False}]


@pytest.mark.asyncio
async def test_crypto_com_without_a_bid_uses_the_last_trade_and_drops_what_has_no_price_or_no_pair():
    connector = FakeConnector(
        symbol_map={"BTC_USD": PAIR, "ETH_USD": "ETH-USD"},
        tickers=spot_tickers(
            {"i": "BTC_USD", "b": None, "k": "60010", "a": "59000.5"},
            {"i": "ETH_USD", "b": None, "k": None, "a": None},
            {"i": "BTCUSD-PERP", "b": "1", "k": "3", "a": "2"},
        ),
    )
    tickers = await fetch_tickers(connector, "crypto_com", raise_on_error=True)
    assert {pair: ticker.price for pair, ticker in tickers.items()} == {PAIR: Decimal("59000.5")}


@pytest.mark.asyncio
async def test_crypto_com_reads_every_row_also_behind_one_it_does_not_know():
    """The code is a number here, as the schema of the documentation has it; its example prints a text."""
    answer = spot_tickers(
        {"i": "BTCUSD-PERP", "b": "1", "k": "3", "a": "2"},
        {"i": "BTC_USD", "b": "59990", "k": "60010", "a": "1"},
        {"i": "ETH_USD", "b": "2990", "k": "3010", "a": "1"},
        {"i": "SOL_USD", "b": "149", "k": "151", "a": "1"},
    )
    connector = FakeConnector(
        symbol_map={"BTC_USD": PAIR, "ETH_USD": "ETH-USD", "SOL_USD": "SOL-USD"}, tickers={**answer, "code": 0})

    tickers = await fetch_tickers(connector, "crypto_com", raise_on_error=True)

    assert {pair: ticker.price for pair, ticker in tickers.items()} == {
        PAIR: Decimal("60000"), "ETH-USD": Decimal("3000"), "SOL-USD": Decimal("150")}


GOOD_ROW = {"i": "BTC_USD", "b": "59990", "k": "60010", "a": "1"}


@pytest.mark.parametrize("answer", [
    {**spot_tickers(GOOD_ROW), "code": "10001"},
    {"id": "-1", "method": "public/get-tickers", "code": 42901, "message": "made up"},
    {"code": "0"},
    {"code": "0", "result": None},
    {"code": "0", "result": {"data": None}},
    {"code": "0", "result": {"data": {"BTC_USD": GOOD_ROW}}},
    {"code": "0", "result": {"data": ["BTC_USD"]}},
    {"code": "0", "result": {"data": []}},
    {"result": spot_tickers(GOOD_ROW)["result"]},
    [GOOD_ROW],
    None,
])
def test_a_crypto_com_answer_that_is_no_success_leaves_the_last_prices_alone(answer):
    connector = FakeConnector(symbol_map={"BTC_USD": PAIR}, tickers=spot_tickers(GOOD_ROW))
    service = market_data_service_for(crypto_com=connector)
    client = client_for(service)
    assert client.get("/market-data/tickers", params={"connectors": "crypto_com"}).status_code == 200
    service._ticker_updated_at["crypto_com"] = 1.0  # a time the refresh below could not produce

    connector.tickers = answer
    response = client.get("/market-data/tickers", params={"connectors": "crypto_com", "refresh": True})

    assert response.status_code == 502
    assert "'crypto_com': the ticker answer has code" in response.json()["detail"]
    assert service.get_tickers()["crypto_com"][PAIR].price == Decimal("60000")
    assert service.ticker_updated_at("crypto_com") == 1.0


@pytest.mark.parametrize("time_of_the_row, is_used", [
    (published(15), True),
    (published(16), False),
    (published(-15), True),  # a clock that is a little off
    (published(-16), False),
    (None, False),
    ("NaN", False),
    ("yesterday", False),
])
@pytest.mark.asyncio
async def test_crypto_com_uses_a_price_only_with_a_recent_publication_time(time_of_the_row, is_used):
    connector = FakeConnector(
        symbol_map={"BTC_USD": PAIR, "ETH_USD": "ETH-USD"},
        tickers=spot_tickers({**GOOD_ROW, "t": time_of_the_row}, {"i": "ETH_USD", "b": "2990", "k": "3010", "a": "1"}),
    )
    tickers = await fetch_tickers(connector, "crypto_com", raise_on_error=True)
    assert set(tickers) == ({PAIR, "ETH-USD"} if is_used else {"ETH-USD"})
    assert all(ticker.timestamp <= NOW for ticker in tickers.values())


@pytest.mark.asyncio
async def test_an_answer_with_old_prices_only_is_an_error_that_says_so():
    connector = FakeConnector(symbol_map={"BTC_USD": PAIR}, tickers=spot_tickers({**GOOD_ROW, "t": published(3600)}))
    with pytest.raises(TickerFetchError, match="the answer is old, or the clock of this machine is off"):
        await fetch_tickers(connector, "crypto_com", raise_on_error=True)


@pytest.mark.asyncio
async def test_a_holding_on_crypto_com_is_never_priced_from_an_old_ticker():
    connector = FakeConnector(
        balances={"BTC": Decimal("0.5"), "ETH": Decimal("2")},
        last_prices={PAIR: 60000.0},
        symbol_map={"BTC_USD": PAIR, "ETH_USD": "ETH-USD"},
        tickers=spot_tickers(
            {"i": "BTC_USD", "b": "9990", "k": "10010", "a": "1", "t": published(3600)},
            {"i": "ETH_USD", "b": "2990", "k": "3010", "a": "1"},
        ),
    )
    pool = market_data_service_for(crypto_com=connector)
    await pool.fetch_connector_tickers("crypto_com")

    holdings = await accounts_service_for(pool)._get_connector_tokens_info(connector, "crypto_com")

    assert {h["token"]: h["price"] for h in holdings} == {"BTC": 60000.0, "ETH": 3000.0}
    assert connector.asked_pairs == [PAIR]  # the connector is asked for the price the tickers no longer have


@pytest.mark.parametrize("answer, seconds", [
    (None, 3600),  # nothing that can be read
    (spot_tickers(GOOD_ROW), 3600),  # the same answer again, by then an hour old
    (None, -3600),  # the clock of this machine was set back in the meantime
])
@pytest.mark.asyncio
async def test_no_price_of_crypto_com_outlives_an_outage(clock, answer, seconds):
    connector = FakeConnector(
        balances={"BTC": Decimal("0.5")},
        last_prices={PAIR: 50000.0},
        symbol_map={"BTC_USD": PAIR},
        tickers=spot_tickers(GOOD_ROW),
    )
    pool = market_data_service_for(crypto_com=connector)
    await pool._collect_all_tickers()
    assert pool.get_rate_for_connector("crypto_com", "BTC", "USD") == Decimal("60000")
    assert pool.get_pair_rate(PAIR) == Decimal("60000")

    clock.now += seconds
    connector.tickers = answer
    await pool._collect_all_tickers()

    assert pool.get_rate_for_connector("crypto_com", "BTC", "USD") is None
    assert pool.get_pair_rate(PAIR) is None
    assert pool.prices == {}
    holdings = await accounts_service_for(pool)._get_connector_tokens_info(connector, "crypto_com")
    assert [(h["token"], h["price"], h["value"]) for h in holdings] == [("BTC", 50000.0, 25000.0)]
    # The last answer can still be looked at, with the time it is from.
    assert pool.get_tickers()["crypto_com"][PAIR].timestamp == NOW - 1
    assert pool.ticker_updated_at("crypto_com") == NOW


@pytest.mark.asyncio
async def test_a_price_of_crypto_com_leaves_the_pool_at_its_age_without_waiting_for_a_collection(clock):
    connector = FakeConnector(symbol_map={"BTC_USD": PAIR}, tickers=spot_tickers(GOOD_ROW))
    pool = market_data_service_for(crypto_com=connector)
    pool._tickers["kraken"] = {PAIR: Ticker(price=Decimal("50000"), timestamp=NOW - 5)}
    await pool.fetch_connector_tickers("crypto_com")

    clock.now = NOW + 14  # published 15 seconds ago
    assert pool.get_pair_rate(PAIR) == Decimal("60000")
    assert pool.get_rate_for_connector("crypto_com", "BTC", "USD") == Decimal("60000")

    clock.now = NOW + 15
    assert pool.get_rate_for_connector("crypto_com", "BTC", "USD") is None
    assert pool.get_pair_rate(PAIR) == Decimal("50000")  # the other exchange that has the pair takes over
    assert pool.prices == {PAIR: Decimal("50000")}

    clock.now = NOW + 3600  # a ticker without a publication time of its own is kept as before
    assert pool.get_rate_for_connector("kraken", "BTC", "USD") == Decimal("50000")
    assert pool.get_pair_rate(PAIR) == Decimal("50000")


# ==================== Order book depth ====================

DEPTH_QUESTIONS = {
    "/market-data/order-book": {"depth": 5},
    "/market-data/order-book/price-for-volume": {"volume": 3},
    "/market-data/order-book/volume-for-price": {"price": 102},
    "/market-data/order-book/price-for-quote-volume": {"quote_volume": 300},
    "/market-data/order-book/quote-volume-for-price": {"price": 102},
    "/market-data/order-book/vwap-for-volume": {"volume": 7},
}

# Each question for buying and for selling; the plain book has no side.
QUESTIONS_AND_SIDES = [
    (path, is_buy) for path in DEPTH_QUESTIONS
    for is_buy in ((None,) if path == "/market-data/order-book" else (True, False))
]


def ask_depth(client, path, connector_name, is_buy):
    side = {} if is_buy is None else {"is_buy": is_buy}
    question = {"connector_name": connector_name, "trading_pair": PAIR, **side, **DEPTH_QUESTIONS[path]}
    return client.post(path, json=question)


def test_the_questions_below_are_all_there_are():
    """A new route about the order book has to be put on this list, or be named here as one that reads no depth."""
    routes = {route.path for route in market_data.router.routes if route.path.startswith("/market-data/order-book")}
    no_depth = {"/market-data/order-book/diagnostics/{connector_name}", "/market-data/order-book/restart/{connector_name}"}
    assert routes - no_depth == set(DEPTH_QUESTIONS)


@pytest.mark.parametrize("connector_name", ["robinhood", "webull"])
@pytest.mark.parametrize("path, is_buy", QUESTIONS_AND_SIDES)
def test_a_depth_question_is_refused_where_there_are_best_prices_only(path, is_buy, connector_name):
    """The connector has a book, so without the refusal the placeholder amount would be the answer."""
    service = market_data_service_for(**{connector_name: FakeConnector(book=best_prices_book())})

    response = ask_depth(client_for(service), path, connector_name, is_buy)

    assert response.status_code == 400
    assert f"'{connector_name}' gives best prices only" in response.json()["detail"]
    assert service.connector_service.handed_out == []  # refused before any connector is made or asked


@pytest.mark.parametrize("connector_name", ["kraken", "crypto_com"])
@pytest.mark.parametrize("path, is_buy, expected", [
    ("/market-data/order-book", None, {
        "bids": [{"price": 100.0, "amount": 2.0}, {"price": 99.0, "amount": 5.0}],
        "asks": [{"price": 101.0, "amount": 2.0}, {"price": 102.0, "amount": 5.0}]}),
    ("/market-data/order-book/price-for-volume", True, {"query_volume": 3.0, "result_price": 102.0}),
    ("/market-data/order-book/price-for-volume", False, {"query_volume": 3.0, "result_price": 99.0}),
    ("/market-data/order-book/volume-for-price", True, {"query_price": 102.0, "result_volume": 7.0}),
    ("/market-data/order-book/vwap-for-volume", True, {"query_volume": 7.0, "average_price": pytest.approx(712 / 7)}),
    ("/market-data/order-book/vwap-for-volume", False, {"query_volume": 7.0, "average_price": pytest.approx(695 / 7)}),
])
def test_a_depth_question_works_as_before_where_there_is_depth(path, is_buy, expected, connector_name):
    service = market_data_service_for(**{connector_name: FakeConnector(book=deep_book())})

    response = ask_depth(client_for(service), path, connector_name, is_buy)

    assert response.status_code == 200, response.text
    body = response.json()
    assert {key: body[key] for key in expected} == expected


def test_the_snapshot_of_the_service_is_refused_too():
    service = market_data_service_for(
        webull=FakeConnector(book=best_prices_book()), kraken=FakeConnector(book=deep_book()))

    with pytest.raises(HTTPException) as refusal:
        service.get_order_book_snapshot("webull", PAIR)
    assert refusal.value.status_code == 400

    bids, asks = service.get_order_book_snapshot("kraken", PAIR)
    assert list(bids["amount"]) == [2.0, 5.0] and list(asks["amount"]) == [2.0, 5.0]
