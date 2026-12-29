"""Exercise the API with made-up balances, quotes and books. No engine connector is instantiated."""
import asyncio
import inspect
import logging
from contextlib import asynccontextmanager
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from hummingbot.client.config.config_helpers import get_connector_class
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_row import OrderBookRow

from models.market_data import PriceRequest
from models.trading import PortfolioStateFilterRequest
from routers.market_data import get_prices
from routers.portfolio import get_portfolio_state
from services.accounts_service import AccountsService
from services.market_data_service import MarketDataService
from services.ticker_sources import PUBLISHED_PRICE_MAX_AGE as LIMIT, Ticker
from services.unified_connector_service import UnifiedConnectorService
from services.websocket_manager import WebSocketManager

EXCHANGES = ("robinhood", "webull", "crypto_com")
PAIR = "BTC-USD"
ACCOUNT = "test_account"


def test_engine_connectors_have_the_batch_coroutine():
    for name, expected in zip(EXCHANGES, ("RobinhoodExchange", "WebullExchange", "CryptoComExchange")):
        cls = get_connector_class(name)
        assert cls.__name__ == expected
        method = cls.get_fresh_mid_prices
        assert inspect.iscoroutinefunction(method)
        signature = inspect.signature(method)
        assert list(signature.parameters) == ["self", "trading_pairs"]
        signature.bind(None, trading_pairs=[PAIR])


class LastTrades:
    """A connector without the new engine method. Its last trades are deliberately different."""

    def __init__(self):
        self.balances = {"BTC": Decimal("2")}
        self.failure = None
        self.in_flight_orders = {}
        self.calls = []

    def _set_current_timestamp(self, timestamp):
        self.timestamp = timestamp

    async def _update_balances(self):
        self.calls.append("refresh")
        if self.failure:
            raise self.failure

    def get_all_balances(self):
        self.calls.append("balances")
        return self.balances

    def get_available_balance(self, currency):
        self.calls.append(("available", currency))
        return self.balances[currency]

    async def _get_last_traded_price(self, trading_pair):
        self.calls.append(("trade", trading_pair))
        return 9.0

    async def get_last_traded_prices(self, trading_pairs):
        self.calls.append(("trades", list(trading_pairs)))
        return {pair: 8.0 for pair in trading_pairs}


class Polled(LastTrades):
    def __init__(self):
        super().__init__()
        self.quotes = {PAIR: (Decimal("30.5"), 0.0)}
        self.priced = set()

    async def get_fresh_mid_prices(self, trading_pairs):
        self.calls.append(("quotes", list(trading_pairs)))
        self.priced.update(self.quotes)
        return self.quotes

    def get_available_balance(self, currency):
        units = super().get_available_balance(currency)
        if currency == "USD":
            return units
        # Model Webull's reserve. Until the quote arrives nothing can be released.
        return units - Decimal("0.25") if f"{currency}-USD" in self.priced else Decimal("0")


def accounts_for(**connectors):
    registry = UnifiedConnectorService.__new__(UnifiedConnectorService)
    registry._trading_connectors = {ACCOUNT: connectors}
    service = AccountsService.__new__(AccountsService)
    service.accounts_state = {}
    service.default_quote = "USDT"
    service._last_known_prices = {}
    service._connector_service = registry
    service._market_data_service = MarketDataService(registry)
    return service


async def refresh(service, **filters):
    request = PortfolioStateFilterRequest(refresh=True, skip_gateway=True, **filters)
    return (await get_portfolio_state(request, service))[ACCOUNT]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_one_timed_batch_for_only_the_missing_pairs_before_reading_available_units(name, monkeypatch):
    connector = Polled()
    coins = ["BTC", "ETH", "DOT", "SOL", "ADA", "LTC"]
    pairs = [f"{coin}-USD" for coin in coins]
    connector.balances = dict.fromkeys(["USD", *coins, "XRP"], Decimal("2"))
    connector.quotes = {pair: (Decimal(i), 1.0) for i, pair in enumerate(pairs[:-1], 10)}
    service = accounts_for(**{name: connector})
    service._market_data_service._tickers[name] = {"XRP-USD": Ticker(price=Decimal("4"))}
    timeouts = []
    wait_for = asyncio.wait_for

    async def record_timeout(fut, timeout):
        timeouts.append(timeout)
        return await wait_for(fut, timeout)

    monkeypatch.setattr(asyncio, "wait_for", record_timeout)
    holdings = (await refresh(service))[name]
    assert connector.calls == ["refresh", "balances", ("quotes", pairs),
                               *(("available", token) for token in connector.balances)]
    assert timeouts == [10]
    assert [row["token"] for row in holdings] == ["USD", *coins, "XRP"]
    assert [row["price"] for row in holdings] == [1, 10, 11, 12, 13, 14, 0, 4]
    assert [row["value"] for row in holdings] == [2, 20, 22, 24, 26, 28, 0, 8]
    assert [row["available_units"] for row in holdings] == [2, 1.75, 1.75, 1.75, 1.75, 1.75, 0, 0]


@pytest.mark.asyncio
@pytest.mark.parametrize("wall_elapsed, monotonic_elapsed", [(3, 0), (0, 3)])
async def test_rereading_a_quote_does_not_restart_either_clock(monkeypatch, wall_elapsed, monotonic_elapsed):
    wall, monotonic = 1000.0, 500.0
    monkeypatch.setattr("services.accounts_service.time", SimpleNamespace(time=lambda: wall, monotonic=lambda: monotonic))
    connector = Polled()
    service = accounts_for(webull=connector)
    price = Decimal("30.1234567890123456789")
    for age in (LIMIT - 5, LIMIT - 2):
        connector.quotes = {PAIR: (price, age)}
        assert (await refresh(service))["webull"][0]["price"] == float(price)
        assert service._last_known_prices["webull", PAIR] == (price, wall - age, monotonic - age)
        if age == LIMIT - 5:
            wall += 3
            monotonic += 3

    connector.quotes = {}
    assert (await refresh(service))["webull"][0]["price"] == float(price)
    wall += wall_elapsed
    monotonic += monotonic_elapsed
    assert (await refresh(service))["webull"][0]["price"] == 0
    assert ("webull", PAIR) not in service._last_known_prices


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_prices_route_returns_only_requested_finite_prices_from_one_batch(name):
    connector = Polled()
    connector.quotes.update({
        "NAN-USD": (Decimal("NaN"), 0),
        "INF-USD": (Decimal("Infinity"), 0),
        "HUGE-USD": (Decimal("1e999"), 0),
        "ZERO-USD": (Decimal("0"), 0),
        "NEG-USD": (Decimal("-2"), 0),
        "OLD-USD": (Decimal("1"), LIMIT + 1),
        "AGE-USD": (Decimal("1"), float("nan")),
        "FUTURE-USD": (Decimal("1"), -1),
        "ETH-USD": (Decimal("12.5"), LIMIT),
    })
    pairs = [*connector.quotes, "MISSING-USD"]
    connector.quotes["EXTRA-USD"] = (Decimal("99"), 0)
    service = accounts_for(**{name: connector})
    result = await get_prices(PriceRequest(connector_name=name, trading_pairs=pairs), service._market_data_service)
    assert result.prices == {PAIR: 30.5, "ETH-USD": 12.5}
    assert connector.calls == [("quotes", pairs)]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_prices_route_times_out_and_cancels_a_silent_batch(name, monkeypatch):
    class Silent(LastTrades):
        async def get_fresh_mid_prices(self, trading_pairs):
            self.calls.append(("quotes", list(trading_pairs)))
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.calls.append("cancelled")
                raise

    timeouts = []

    async def short_wait(fut, timeout):
        timeouts.append(timeout)
        return await asyncio.wait_for(fut, timeout=0.05)

    monkeypatch.setattr("services.polled_connectors.asyncio", SimpleNamespace(wait_for=short_wait))
    connector = Silent()
    service = accounts_for(**{name: connector})
    pairs = [PAIR, "ETH-USD"]
    request = PriceRequest(connector_name=name, trading_pairs=pairs)
    async with asyncio.timeout(2):
        result = await get_prices(request, service._market_data_service)
    assert timeouts == [10]
    assert connector.calls == [("quotes", pairs), "cancelled"]
    assert result.prices == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_older_engine_gives_no_prices_even_when_last_trades_exist(name):
    connector = LastTrades()
    service = accounts_for(**{name: connector})
    request = PriceRequest(connector_name=name, trading_pairs=[PAIR])
    assert (await get_prices(request, service._market_data_service)).prices == {}
    assert (await refresh(service))[name] == [
        {"token": "BTC", "units": 2, "available_units": 2, "price": 0, "value": 0}
    ]
    assert connector.calls == ["refresh", "balances", ("available", "BTC")]
    assert service._last_known_prices == {}


@pytest.mark.asyncio
async def test_quote_failure_keeps_the_new_balance_and_does_not_disclose_the_error(caplog):
    class Unpriced(LastTrades):
        async def get_fresh_mid_prices(self, trading_pairs):
            self.calls.append(("quotes", list(trading_pairs)))
            raise OSError("made-up private detail")

    connector = Unpriced()
    service = accounts_for(robinhood=connector)
    request = PriceRequest(connector_name="robinhood", trading_pairs=[PAIR])
    assert (await get_prices(request, service._market_data_service)).prices == {}
    assert (await refresh(service))["robinhood"] == [
        {"token": "BTC", "units": 2, "available_units": 2, "price": 0, "value": 0}
    ]
    assert connector.calls == [("quotes", [PAIR]), "refresh", "balances", ("quotes", [PAIR]), ("available", "BTC")]
    assert "made-up private detail" not in caplog.text


@pytest.mark.asyncio
async def test_other_connectors_still_use_last_trades_and_read_available_first():
    connector = Polled()
    service = accounts_for(kraken=connector)
    request = PriceRequest(connector_name="kraken", trading_pairs=[PAIR])
    assert (await get_prices(request, service._market_data_service)).prices == {PAIR: 8.0}
    assert (await refresh(service))["kraken"][0]["price"] == 9.0
    assert connector.calls == [("trades", [PAIR]), "refresh", "balances", ("available", "BTC"), ("trade", PAIR)]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_public_refresh_propagates_a_failed_read_only_for_polled_connectors(name):
    connector = Polled()
    connector.failure = OSError("no balance answer")
    registry = accounts_for()._connector_service
    with pytest.raises(OSError, match="no balance answer"):
        await registry.refresh_connector_state(connector, name, ACCOUNT)
    await registry.refresh_connector_state(connector, "kraken", ACCOUNT)
    assert connector.calls == ["refresh", "refresh"]


@pytest.mark.asyncio
async def test_bulk_refresh_logs_a_polled_failure_once_without_account_or_exception_details(caplog):
    connector = Polled()
    connector.failure = OSError("made-up private detail")
    registry = accounts_for(webull=connector)._connector_service
    with caplog.at_level(logging.ERROR, logger="services.unified_connector_service"):
        await registry.update_all_trading_connector_states()
    assert connector.calls == ["refresh"]
    messages = [record.getMessage() for record in caplog.records if record.name == "services.unified_connector_service"]
    assert len(messages) == 1 and "webull" in messages[0]
    assert "OSError" in messages[0]
    assert ACCOUNT not in caplog.text
    assert "made-up private detail" not in caplog.text


class History:
    def __init__(self):
        self.saved = asyncio.Event()
        self.rows = {}

    @asynccontextmanager
    async def get_session_context(self):
        yield self
        self.saved.set()


class Repository:
    def __init__(self, session):
        self.session = session

    async def save_account_state(self, account_name, connector_name, tokens_info, snapshot_timestamp=None):
        self.session.rows[account_name, connector_name] = tokens_info


async def scheduled_refresh(service, accounts=()):
    """Run the real parallel refresh through the end of one history snapshot."""
    async def no_wallets(chain_networks=None):
        pass

    service.list_accounts = lambda: list(accounts)
    service._update_gateway_balances = no_wallets
    service.update_account_state_interval = 3600
    task = asyncio.create_task(service.update_account_state_loop())
    try:
        await asyncio.wait_for(service.db_manager.saved.wait(), timeout=5)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
@pytest.mark.parametrize("scheduled", [True, False])
@pytest.mark.parametrize("name", EXCHANGES)
async def test_failed_balance_refresh_omits_only_that_exchange_until_recovery(name, scheduled, monkeypatch, caplog):
    connector = Polled()
    service = accounts_for(**{name: connector, "kraken": LastTrades()})
    monkeypatch.setattr("services.accounts_service.AccountRepository", Repository)
    service.db_manager = History()
    assert (await refresh(service))[name][0]["value"] == 61

    connector.failure = OSError("made-up private detail")
    connector.calls.clear()
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        if scheduled:
            await scheduled_refresh(service)
        else:
            assert await refresh(service, connector_names=[name]) == {}
            await service.dump_account_state()

    assert connector.calls == ["refresh"]
    state = await get_portfolio_state(PortfolioStateFilterRequest(), service)
    assert set(state[ACCOUNT]) == {"kraken"}
    assert state[ACCOUNT]["kraken"][0]["value"] == 18
    assert service.db_manager.rows == {(ACCOUNT, "kraken"): state[ACCOUNT]["kraken"]}
    messages = [record.getMessage() for record in caplog.records if record.name in {
        "services.accounts_service", "services.unified_connector_service"
    }]
    assert len(messages) == 1
    assert name in messages[0] and "balance" in messages[0].lower()
    assert "refresh" in messages[0] and "OSError" in messages[0]
    assert "made-up private detail" not in caplog.text

    connector.failure = None
    connector.balances = {"BTC": Decimal("3")}
    service.db_manager = History()
    if scheduled:
        await scheduled_refresh(service)
    else:
        await refresh(service)
        await service.dump_account_state()
    assert service.get_accounts_state()[ACCOUNT][name][0]["value"] == 91.5
    assert service.db_manager.rows[ACCOUNT, name][0]["value"] == 91.5


class Reloaded(Polled):
    async def _initialize_trading_pair_symbol_map(self):
        pass

    async def _update_trading_rules(self):
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
async def test_failed_credential_reload_omits_balances_before_the_next_scheduled_read(name, monkeypatch, caplog):
    service = accounts_for(**{name: Polled(), "kraken": LastTrades()})
    assert (await refresh(service))[name][0]["value"] == 61
    registry = service._connector_service
    registry._connector_locks = {}
    registry._orders_recorders = {}
    registry._funding_recorders = {}
    registry._metrics_collectors = {}
    registry.secrets_manager = None
    replacement = Reloaded()
    replacement.failure = OSError("made-up private detail")
    registry._create_trading_connector = lambda account_name, connector_name: replacement
    path = f"credentials/{ACCOUNT}/connectors/{name}.yml"

    # Exercise the real stop and replacement, keeping all credential operations in memory.
    with (
        patch("services.accounts_service.fs_util", autospec=True) as files,
        patch("services.unified_connector_service.BackendAPISecurity", autospec=True) as security,
        patch("services.unified_connector_service.AllConnectorSettings.get_connector_config_keys", autospec=True),
        patch("services.unified_connector_service.HummingbotAPIConfigAdapter", autospec=True),
        caplog.at_level(logging.WARNING),
    ):
        files.path_exists.return_value = True
        files.read_file.return_value = "made-up original"
        security.login_account.return_value = True
        caplog.clear()
        with pytest.raises(OSError, match="made-up private detail"):
            await service.add_credentials(ACCOUNT, name, {})
        security.update_connector_keys.assert_called_once()
        files.ensure_file_and_dump_text.assert_called_once_with(path, "made-up original")

    assert replacement.calls == ["refresh"]
    assert not registry.is_trading_connector_initialized(ACCOUNT, name)
    messages = [record.getMessage() for record in caplog.records if record.name == "services.accounts_service"]
    assert len(messages) == 1 and name in messages[0] and "OSError" in messages[0]
    assert ACCOUNT not in caplog.text
    assert "made-up private detail" not in caplog.text
    assert set((await get_portfolio_state(PortfolioStateFilterRequest(), service))[ACCOUNT]) == {"kraken"}
    assert await refresh(service, connector_names=[name]) == {}
    monkeypatch.setattr("services.accounts_service.AccountRepository", Repository)
    service.db_manager = History()
    await service.dump_account_state()
    assert set(service.db_manager.rows) == {(ACCOUNT, "kraken")}

    recovered = Polled()
    recovered.balances = {"BTC": Decimal("3")}
    registry._trading_connectors[ACCOUNT][name] = recovered
    assert (await refresh(service))[name][0]["value"] == 91.5


@pytest.mark.asyncio
async def test_initialization_failure_before_balances_reports_only_the_operation_and_error_type(caplog):
    service = accounts_for(webull=Polled())
    assert (await refresh(service))["webull"][0]["value"] == 61
    registry = service._connector_service
    registry.clear_trading_connector(ACCOUNT, "webull")
    registry._connector_locks = {}
    registry.list_available_credentials = lambda account_name: ["webull"]
    service.list_accounts = lambda: [ACCOUNT]

    def unavailable(account_name, connector_name):
        raise ValueError("made-up private detail")

    registry._create_trading_connector = unavailable
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        await service.check_all_connectors()
    assert service.get_accounts_state()[ACCOUNT] == {}
    messages = [record.getMessage() for record in caplog.records if record.name == "services.accounts_service"]
    assert len(messages) == 1
    assert "initialize" in messages[0] and "webull" in messages[0] and "ValueError" in messages[0]
    assert ACCOUNT not in caplog.text
    assert "made-up private detail" not in caplog.text


@pytest.mark.asyncio
async def test_failed_balance_read_while_reloading_a_connector_also_removes_old_rows(monkeypatch, caplog):
    quoting, release = asyncio.Event(), asyncio.Event()

    class Original(Polled):
        async def get_fresh_mid_prices(self, trading_pairs):
            quoting.set()
            await release.wait()
            return await super().get_fresh_mid_prices(trading_pairs)

    service = accounts_for(webull=Original(), kraken=LastTrades())
    release.set()
    assert (await refresh(service))["webull"][0]["value"] == 61
    registry = service._connector_service
    replacement = Reloaded()
    replacement.failure = OSError("made-up private detail")
    registry._connector_locks = {}
    registry.list_available_credentials = lambda account_name: ["webull"]
    registry._create_trading_connector = lambda account_name, connector_name: replacement
    monkeypatch.setattr("services.accounts_service.AccountRepository", Repository)
    service.db_manager = History()

    quoting.clear()
    release.clear()
    pending = asyncio.create_task(refresh(service, connector_names=["webull"]))
    try:
        await asyncio.wait_for(quoting.wait(), timeout=2)
        registry.clear_trading_connector(ACCOUNT, "webull")
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            await scheduled_refresh(service, accounts=[ACCOUNT])
    finally:
        release.set()
        result = await pending
    assert result == {}
    assert replacement.calls == ["refresh"]
    assert set(service.get_accounts_state()[ACCOUNT]) == {"kraken"}
    assert set(service.db_manager.rows) == {(ACCOUNT, "kraken")}
    messages = [record.getMessage() for record in caplog.records if record.name == "services.accounts_service"]
    assert len(messages) == 1 and "webull" in messages[0] and "balance" in messages[0].lower()
    assert "initialize" in messages[0] and "OSError" in messages[0]
    assert ACCOUNT not in caplog.text
    assert "made-up private detail" not in caplog.text


@pytest.mark.asyncio
async def test_an_older_scheduled_read_cannot_restore_balances_after_a_failed_portfolio_refresh(monkeypatch):
    priced, release = asyncio.Event(), asyncio.Event()

    class Fast(Polled):
        def get_available_balance(self, currency):
            priced.set()
            return super().get_available_balance(currency)

    class Slow(LastTrades):
        async def _update_balances(self):
            await release.wait()

    connector = Fast()
    service = accounts_for(webull=connector, kraken=Slow())
    monkeypatch.setattr("services.accounts_service.AccountRepository", Repository)
    service.db_manager = History()
    scheduled = asyncio.create_task(scheduled_refresh(service))
    try:
        await asyncio.wait_for(priced.wait(), timeout=2)
        connector.failure = OSError("gate closed")
        assert await refresh(service, connector_names=["webull"]) == {}
    finally:
        release.set()
        await scheduled

    assert connector.calls.count("refresh") == 2
    assert set(service.get_accounts_state()[ACCOUNT]) == {"kraken"}
    assert set(service.db_manager.rows) == {(ACCOUNT, "kraken")}


@pytest.mark.asyncio
@pytest.mark.parametrize("scheduled", [True, False])
async def test_other_exchanges_still_show_their_cached_balances_on_failure(scheduled, monkeypatch):
    connector = LastTrades()
    connector.failure = OSError("made-up failure")
    service = accounts_for(kraken=connector)
    if scheduled:
        monkeypatch.setattr("services.accounts_service.AccountRepository", Repository)
        service.db_manager = History()
        await scheduled_refresh(service)
    else:
        await refresh(service)
    assert service.get_accounts_state()[ACCOUNT]["kraken"][0]["value"] == 18
    assert connector.calls == ["refresh", "balances", ("available", "BTC"), ("trade", PAIR)]


@pytest.mark.asyncio
@pytest.mark.parametrize("selected", ["nonkyc", "webull"])
async def test_connector_filter_does_not_change_the_next_portfolio_response(selected):
    service = accounts_for(nonkyc=LastTrades(), webull=Polled(), kraken=LastTrades())
    await refresh(service)
    service.accounts_state["second"] = {"kraken": [{"token": "USD", "units": 2}]}
    original = {account: dict(connectors) for account, connectors in service.get_accounts_state().items()}
    request = PortfolioStateFilterRequest(connector_names=[selected])
    assert await get_portfolio_state(request, service) == {
        ACCOUNT: {selected: original[ACCOUNT][selected]}, "second": {}
    }
    assert await get_portfolio_state(PortfolioStateFilterRequest(), service) == original


class Socket:
    def __init__(self):
        self.frames = []

    async def send_json(self, data, mode="text"):
        self.frames.append(data)


class Books:
    def __init__(self, books=(), ready=True):
        self.books = iter(books)
        self.ready = ready
        self.calls = []
        self.finished = asyncio.Event()

    async def initialize_order_book(self, connector_name, trading_pair, account_name=None, timeout=30.0):
        self.calls.append(("initialize", connector_name, trading_pair))
        return self.ready

    def get_order_book(self, connector_name, trading_pair, account_name=None):
        self.calls.append(("read", connector_name, trading_pair))
        book = next(self.books, None)
        if book is None:
            self.finished.set()
        return book


def book(uid, bid=None):
    result = OrderBook()
    bids = [] if bid is None else [OrderBookRow(bid, 2.0, uid)]
    asks = [] if bid is None else [OrderBookRow(bid + 1, 3.0, uid)]
    result.apply_snapshot(bids, asks, uid)
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["crypto_com", "kraken"])
async def test_live_book_reports_empty_and_filled_again_at_the_same_id_only_for_polled(name):
    full, empty, refilled = book(7, 10), book(7), book(7, 12)
    # The next clear and refill happen between two looks at the book.
    changed = book(7, 14)
    assert {item.last_diff_uid or item.snapshot_uid for item in (full, empty, refilled, changed)} == {7}
    market = Books([full, full, empty, empty, refilled, refilled, changed, changed, book(8, 15)])
    manager = WebSocketManager(market)
    socket = Socket()
    sub_id = f"order_book_{name}_{PAIR}"
    try:
        await manager.handle_subscribe("client", socket, {
            "connector": name, "trading_pair": PAIR, "type": "order_book", "update_interval": 0.25,
        })
        assert socket.frames == [{"type": "subscribed", "subscription_id": sub_id}]
        await asyncio.wait_for(market.finished.wait(), timeout=10)
    finally:
        manager.shutdown()
        await asyncio.sleep(0)

    expected = [{"bids": [[10, 2]], "asks": [[11, 3]]}]
    if name == "crypto_com":
        expected.extend([{"bids": [], "asks": []}, {"bids": [[12, 2]], "asks": [[13, 3]]}])
        expected.append({"bids": [[14, 2]], "asks": [[15, 3]]})
    expected.append({"bids": [[15, 2]], "asks": [[16, 3]]})
    assert [frame["data"] for frame in socket.frames[1:]] == expected
    assert all(frame["type"] == "order_book" and frame["subscription_id"] == sub_id for frame in socket.frames[1:])


@pytest.mark.asyncio
async def test_refused_repeat_keeps_the_existing_book_stream_until_a_successful_replacement():
    market, socket = Books([book(7)]), Socket()
    manager = WebSocketManager(market)
    request = {"type": "order_book", "connector": "crypto_com", "trading_pair": PAIR,
               "update_interval": 0.25, "depth": 1}
    sub_id = f"order_book_crypto_com_{PAIR}"
    confirmation = {"type": "subscribed", "subscription_id": sub_id}
    try:
        await manager.handle_subscribe("client", socket, request)
        original = manager._connections["client"][sub_id]
        await asyncio.wait_for(market.finished.wait(), timeout=5)
        assert socket.frames[0] == confirmation
        assert socket.frames[1]["data"] == {"bids": [], "asks": []}

        request["depth"] = 2
        market.ready = False
        await manager.handle_subscribe("client", socket, request)
        assert [frame["type"] for frame in socket.frames] == ["subscribed", "order_book", "error"]
        assert manager._connections["client"].get(sub_id) is original
        assert original.depth == 1

        market.finished.clear()
        market.books = iter([book(7, 12)])
        await asyncio.wait_for(market.finished.wait(), timeout=5)
        assert len(socket.frames) == 4
        assert socket.frames[-1]["subscription_id"] == sub_id
        assert socket.frames[-1]["data"] == {"bids": [[12, 2]], "asks": [[13, 3]]}

        market.ready = True
        await manager.handle_subscribe("client", socket, request)
        await asyncio.sleep(0)
        assert original.task.done()
        assert manager._connections["client"][sub_id].depth == 2
        assert socket.frames[-1] == confirmation
    finally:
        manager.shutdown()
        await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", EXCHANGES)
@pytest.mark.parametrize("interval", [1.0, "invalid"])
async def test_no_public_trade_subscription_or_book_setup(name, interval):
    market, socket = Books(), Socket()
    manager = WebSocketManager(market)
    try:
        await manager.handle_subscribe("client", socket, {
            "type": "trades", "connector": name, "trading_pair": PAIR, "update_interval": interval,
        })
        assert socket.frames == [{"type": "error", "message": f"The exchange '{name}' provides no public trades here."}]
        assert market.calls == []
        assert not manager._connections.get("client")
    finally:
        manager.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_tracker", [True, False])
async def test_failed_book_setup_never_confirms_a_subscription(missing_tracker):
    # A missing tracker also exercises the real registry's setup result.
    market = accounts_for(crypto_com=Polled())._market_data_service if missing_tracker else Books(ready=False)
    manager = WebSocketManager(market)
    socket = Socket()
    try:
        await manager.handle_subscribe("client", socket, {
            "type": "order_book", "connector": "crypto_com", "trading_pair": PAIR,
        })
        assert len(socket.frames) == 1
        assert socket.frames[0]["type"] == "error"
        assert "order book" in socket.frames[0]["message"].lower()
        assert not manager._connections.get("client")
        if not missing_tracker:
            assert market.calls == [("initialize", "crypto_com", PAIR)]
    finally:
        manager.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ValueError, OSError])
async def test_book_setup_exception_refuses_subscription_without_relaying_private_details(failure):
    class Unavailable(Books):
        async def initialize_order_book(self, connector_name, trading_pair, account_name=None, timeout=30.0):
            await super().initialize_order_book(connector_name, trading_pair, account_name, timeout)
            raise failure("made-up private detail")

    market, socket = Unavailable(), Socket()
    manager = WebSocketManager(market)
    try:
        await manager.handle_subscribe("client", socket, {
            "type": "order_book", "connector": "crypto_com", "trading_pair": PAIR,
        })
        assert market.calls == [("initialize", "crypto_com", PAIR)]
        assert socket.frames == [{
            "type": "error", "message": f"Could not initialize the order book for crypto_com/{PAIR}.",
        }]
        assert not manager._connections.get("client")
    finally:
        manager.shutdown()


@pytest.mark.asyncio
async def test_other_connectors_still_subscribe_when_initialization_returns_false():
    market, socket = Books(ready=False), Socket()
    manager = WebSocketManager(market)
    try:
        await manager.handle_subscribe("client", socket, {
            "type": "order_book", "connector": "kraken", "trading_pair": PAIR,
        })
        assert socket.frames == [{"type": "subscribed", "subscription_id": f"order_book_kraken_{PAIR}"}]
        assert market.calls == [("initialize", "kraken", PAIR)]
    finally:
        manager.shutdown()
