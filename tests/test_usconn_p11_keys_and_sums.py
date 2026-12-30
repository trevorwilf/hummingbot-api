"""B6-P11. Fake credentials, connectors, database sessions and broker only."""
import asyncio
import json
import logging
from contextlib import asynccontextmanager
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from hummingbot.client.config.security import Security
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.data_type.order_book_row import OrderBookRow

from deps import get_accounts_service, get_market_data_service
from models.trading import PortfolioStateFilterRequest
from routers import market_data, portfolio
from services import accounts_service, unified_connector_service
from services.accounts_service import AccountsService
from services.market_data_service import MarketDataService
from services.portfolio_analytics_service import PortfolioAnalyticsService
from services.ticker_sources import PUBLISHED_PRICE_MAX_AGE, Ticker
from services.unified_connector_service import ConnectorChangedError, UnifiedConnectorService
from services.websocket_manager import WebSocketManager
from utils import mqtt_manager, security
from utils.file_system import fs_util
from utils.security import BackendAPISecurity

ACCOUNT = "fake_account"
PAIR = "BTC-USD"


class Pause:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def wait(self):
        await asyncio.wait_for(self.entered.wait(), timeout=3)

    async def __call__(self):
        self.entered.set()
        await self.release.wait()


class Exchange:
    def __init__(self, units=1):
        self.balances = {"USD": Decimal(units)}
        self.in_flight_orders = {}
        self.start_pause = self.read_pause = self.stop_pause = None
        self.failure = None
        self.running = False
        self.stops = 0
        self.reads = 0

    async def _initialize_trading_pair_symbol_map(self):
        pass

    async def _update_trading_rules(self):
        pass

    def _set_current_timestamp(self, now):
        pass

    async def start_network(self):
        self.running = True
        if self.start_pause:
            await self.start_pause()

    async def stop_network(self):
        if self.running:
            self.stops += 1
            self.running = False
            if self.stop_pause:
                await self.stop_pause()

    async def _update_balances(self):
        self.reads += 1
        if self.read_pause:
            await self.read_pause()
        if self.failure:
            raise self.failure

    def get_all_balances(self):
        return self.balances

    def get_available_balance(self, token):
        return self.balances[token]


class History:
    def __init__(self):
        self.saved = {}
        self.done = asyncio.Event()

    @asynccontextmanager
    async def get_session_context(self):
        yield self
        self.done.set()

    async def save_account_state(self, account, name, rows, timestamp):
        self.saved[account, name] = rows


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setattr(unified_connector_service.AllConnectorSettings, "get_connector_settings", lambda: {})
    registry = UnifiedConnectorService(secrets_manager=None)
    registry._trading_connectors[ACCOUNT] = {}
    service = AccountsService.__new__(AccountsService)
    service.accounts_state = {ACCOUNT: {}}
    service.default_quote = "USDT"
    service._last_known_prices = {}
    service._connector_service = registry
    service._market_data_service = MarketDataService(registry)
    service.portfolio_analytics_service = PortfolioAnalyticsService()
    service.db_manager = History()
    service.update_account_state_interval = 3600
    service._update_gateway_balances = AsyncMock()
    monkeypatch.setattr(accounts_service, "AccountRepository", lambda session: session)

    # The fake file provides the identity used by the next real registry start.
    files = {}
    exchanges = {}
    written = asyncio.Event()

    def save(account, config):
        files[config.connector] = config.fake_key
        written.set()

    def restore(path, original):
        files[path.split("/")[-1][:-4]] = original

    def create(account, name):
        return exchanges[files[name]]

    fs = SimpleNamespace(
        list_folders=lambda directory: [ACCOUNT],
        list_files=lambda directory: [f"{name}.yml" for name in files] if ACCOUNT in directory else [],
        path_exists=lambda path: path.split("/")[-1][:-4] in files,
        read_file=lambda path: files[path.split("/")[-1][:-4]],
        delete_file=lambda directory, file_name: files.pop(file_name[:-4]),
        delete_folder=lambda directory, folder_name: files.clear(),
        ensure_file_and_dump_text=restore,
    )
    monkeypatch.setattr(accounts_service, "fs_util", fs)
    monkeypatch.setattr(unified_connector_service, "fs_util", fs)
    monkeypatch.setattr(unified_connector_service.AllConnectorSettings, "get_connector_config_keys", lambda name: name)
    monkeypatch.setattr(unified_connector_service, "HummingbotAPIConfigAdapter", lambda name: SimpleNamespace(connector=name))
    monkeypatch.setattr(unified_connector_service, "BackendAPISecurity", SimpleNamespace(
        login_account=lambda **kwargs: True, update_connector_keys=save, decrypt_all=lambda **kwargs: None,
    ))
    registry._create_trading_connector = create
    app = FastAPI()
    app.include_router(portfolio.router)
    app.include_router(market_data.router)
    app.dependency_overrides[get_accounts_service] = lambda: service
    app.dependency_overrides[get_market_data_service] = lambda: service._market_data_service
    return SimpleNamespace(registry=registry, service=service, files=files, exchanges=exchanges,
                           written=written, active=registry.get_account_connectors(ACCOUNT), client=TestClient(app))


async def refresh(api, names=None):
    return await portfolio.get_portfolio_state(
        PortfolioStateFilterRequest(refresh=True, skip_gateway=True, connector_names=names), api.service)


async def replace(api, name, label):
    await api.service.add_credentials(ACCOUNT, name, {"fake_key": label})


class Admissions(dict):
    """Observe even a transient insertion that the next writer would remove."""
    def __init__(self):
        super().__init__()
        self.entries = []

    def __setitem__(self, name, instance):
        self.entries.append(instance)
        super().__setitem__(name, instance)


@pytest.mark.asyncio
@pytest.mark.parametrize("first_write", [False, True])
async def test_latest_save_wins_during_initial_start_or_another_save(api, first_write):
    api.registry._trading_connectors[ACCOUNT] = active = Admissions()
    api.exchanges["fake-first"] = first = Exchange(3)
    api.exchanges["fake-last"] = last = Exchange(7)
    first.start_pause = Pause()
    if first_write:
        start = replace(api, "webull", "fake-first")
    else:
        api.files["webull"] = "fake-first"
        start = api.registry.get_trading_connector(ACCOUNT, "webull")
    starting = asyncio.create_task(start)
    await first.start_pause.wait()
    api.written.clear()
    later = asyncio.create_task(replace(api, "webull", "fake-last"))
    try:
        await asyncio.wait_for(api.written.wait(), timeout=3)
    finally:
        first.start_pause.release.set()
        outcomes = await asyncio.gather(starting, later, return_exceptions=True)
    assert isinstance(outcomes[0], ConnectorChangedError)
    assert outcomes[1] is None
    assert api.files == {"webull": "fake-last"}
    assert active.entries == [last] and active == {"webull": last}
    assert first.stops == 1 and not first.running and last.running
    assert api.service.accounts_state[ACCOUNT]["webull"][0]["value"] == 7


@pytest.mark.asyncio
async def test_overlapping_replacements_during_stop_do_not_tear_down_the_winner(api):
    api.active["webull"] = old = Exchange()
    old.running = True
    old.stop_pause = Pause()
    api.exchanges["fake-middle"] = middle = Exchange(2)
    api.exchanges["fake-last"] = last = Exchange(3)
    earlier = asyncio.create_task(replace(api, "webull", "fake-middle"))
    await old.stop_pause.wait()
    api.written.clear()
    later = asyncio.create_task(replace(api, "webull", "fake-last"))
    try:
        await asyncio.wait_for(api.written.wait(), timeout=3)
        assert "webull" not in api.active
    finally:
        old.stop_pause.release.set()
        results = await asyncio.gather(earlier, later, return_exceptions=True)
    assert isinstance(results[0], ConnectorChangedError) and results[1] is None
    assert old.stops == 1 and middle.reads == 0 and last.running
    assert api.files["webull"] == "fake-last" and api.active["webull"] is last

    # A later independent failure must roll back to the winner of the overlap.
    api.exchanges["fake-refused"] = refused = Exchange()
    refused.failure = ValueError("fake refusal")
    with pytest.raises(ValueError, match="fake refusal"):
        await replace(api, "webull", "fake-refused")
    assert api.files == {"webull": "fake-last"} and not api.active


@pytest.mark.asyncio
@pytest.mark.parametrize("existing", [False, True])
async def test_failed_last_save_restores_only_the_committed_file(api, existing):
    api.exchanges["fake-first"] = first = Exchange()
    api.exchanges["fake-last"] = last = Exchange()
    first.failure = last.failure = ValueError("fake refusal")
    pause = Pause()
    if existing:
        api.files["webull"] = "fake-original"
        api.active["webull"] = old = Exchange(5)
        old.running = True
        old.stop_pause = pause
    else:
        first.read_pause = pause
    earlier = asyncio.create_task(replace(api, "webull", "fake-first"))
    await pause.wait()
    api.written.clear()
    later = asyncio.create_task(replace(api, "webull", "fake-last"))
    try:
        await asyncio.wait_for(api.written.wait(), timeout=3)
        assert api.files["webull"] == "fake-last"
    finally:
        pause.release.set()
        results = await asyncio.gather(earlier, later, return_exceptions=True)
    assert isinstance(results[0], ConnectorChangedError)
    assert isinstance(results[1], ValueError) and last.reads == 1
    assert not api.active and not first.running and not last.running
    assert api.files == ({"webull": "fake-original"} if existing else {})
    api.exchanges["fake-original"] = recovered = Exchange(5)
    await api.service.check_all_connectors()
    assert api.active == ({"webull": recovered} if existing else {})
    assert recovered.running == existing


@pytest.mark.asyncio
async def test_local_rejection_preserves_running_connector_and_snapshot(api, monkeypatch):
    api.files["webull"] = "fake-valid"
    api.active["webull"] = old = Exchange(9)
    old.running = True
    rows = (await refresh(api))[ACCOUNT]["webull"]

    class InvalidConfig:
        def __setattr__(self, name, value):
            raise ValueError("fake invalid field")

    monkeypatch.setattr(unified_connector_service, "HummingbotAPIConfigAdapter", lambda name: InvalidConfig())
    with pytest.raises(ValueError, match="fake invalid field"):
        await replace(api, "webull", "fake-invalid")
    assert api.files == {"webull": "fake-valid"} and not api.written.is_set()
    assert api.active["webull"] is old and old.running and old.stops == 0
    assert api.service.get_accounts_state()[ACCOUNT]["webull"] is rows
    assert post(api, "/portfolio/distribution", {})["total_portfolio_value"] == 9
    await api.service.dump_account_state()
    assert api.service.db_manager.saved[ACCOUNT, "webull"] is rows


@pytest.mark.asyncio
async def test_delete_while_starting_cannot_restore_file_connector_or_history(api):
    api.registry._trading_connectors[ACCOUNT] = active = Admissions()
    api.files["webull"] = "fake-original"
    api.exchanges["fake-starting"] = pending = Exchange(4)
    pending.start_pause = Pause()
    api.service.accounts_state[ACCOUNT]["webull"] = [{"value": 123}]
    starting = asyncio.create_task(replace(api, "webull", "fake-starting"))
    await pending.start_pause.wait()
    try:
        await api.service.delete_credentials(ACCOUNT, "webull")
    finally:
        pending.start_pause.release.set()
    with pytest.raises(ConnectorChangedError):
        await starting
    assert not api.files and not active.entries and pending.stops == 1
    assert await refresh(api) == {ACCOUNT: {}}
    await api.service.dump_account_state()
    assert not api.service.db_manager.saved


@pytest.mark.asyncio
async def test_delete_during_scheduled_start_never_admits_the_connector(api):
    api.registry._trading_connectors[ACCOUNT] = active = Admissions()
    api.files["webull"] = "fake-starting"
    api.exchanges["fake-starting"] = pending = Exchange(4)
    pending.start_pause = Pause()
    task = asyncio.create_task(api.service.update_account_state_loop())
    try:
        await pending.start_pause.wait()
        await api.service.delete_credentials(ACCOUNT, "webull")
        pending.start_pause.release.set()
        await asyncio.wait_for(api.service.db_manager.done.wait(), timeout=3)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert not api.files and not active.entries
    assert pending.stops == 1 and not pending.running
    assert api.service.accounts_state == {ACCOUNT: {}}
    assert not api.service.db_manager.saved


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_after_delete", [False, True])
async def test_account_deletion_invalidates_pending_starts_before_stopping_peers(api, fail_after_delete):
    api.registry._trading_connectors[ACCOUNT] = active = Admissions()
    active["kraken"] = peer = Exchange(3)
    peer.running = True
    peer.stop_pause = Pause()
    await refresh(api)
    api.exchanges["fake-pending"] = pending = Exchange(7)
    pause = Pause()
    if fail_after_delete:
        api.files["webull"] = "fake-original"
        pending.failure = ValueError("fake refusal")
        pending.read_pause = pause
        start = replace(api, "webull", "fake-pending")
    else:
        api.files["webull"] = "fake-pending"
        pending.start_pause = pause
        start = api.registry.get_trading_connector(ACCOUNT, "webull")
    starting = asyncio.create_task(start)
    await pause.wait()
    deleting = asyncio.create_task(api.service.delete_account(ACCOUNT))
    try:
        await peer.stop_pause.wait()
        if fail_after_delete:
            peer.stop_pause.release.set()
            await deleting
            assert not api.files
        pause.release.set()
        with pytest.raises(ConnectorChangedError):
            await asyncio.wait_for(starting, timeout=3)
        if not fail_after_delete:
            with pytest.raises(ConnectorChangedError):
                await replace(api, "mexc", "fake-during-delete")
            assert "mexc" not in api.files
    finally:
        peer.stop_pause.release.set()
        pause.release.set()
        await asyncio.gather(starting, deleting, return_exceptions=True)
    await deleting
    assert active.entries == [peer] and peer.stops == 1
    assert pending.stops == (0 if fail_after_delete else 1) and not pending.running
    assert not api.files and ACCOUNT not in api.registry.get_all_trading_connectors()
    await api.service.check_all_connectors()
    assert await refresh(api) == {}
    await api.service.dump_account_state()
    assert not api.service.db_manager.saved


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True])
async def test_refresh_overlapping_replacement_omits_only_that_account_balance(api, fail):
    api.active["robinhood"] = old = Exchange(8)
    api.active["kraken"] = Exchange(2)
    api.exchanges["fake-new"] = Exchange(19)
    assert (await refresh(api))[ACCOUNT]["robinhood"][0]["value"] == 8
    old.read_pause = Pause()
    old.failure = OSError("fake read failure") if fail else None
    reading = asyncio.create_task(refresh(api))
    await old.read_pause.wait()
    try:
        await asyncio.wait_for(replace(api, "robinhood", "fake-new"), timeout=3)
    finally:
        old.read_pause.release.set()
        answer = await reading
    assert set(answer[ACCOUNT]) == {"kraken"}
    assert answer["@incomplete"]["missing_balances"] == [{"account_name": ACCOUNT, "connector_name": "robinhood"}]
    assert api.service.get_accounts_state()[ACCOUNT]["robinhood"][0]["value"] == 19


@pytest.mark.asyncio
@pytest.mark.parametrize("scheduled", [False, True])
@pytest.mark.parametrize("delete", [False, True])
async def test_slow_peer_cannot_republish_a_deleted_or_older_balance(api, scheduled, delete):
    api.active["kraken"] = fast = Exchange(6)
    api.active["mexc"] = slow = Exchange(8)
    slow.read_pause = Pause()
    task = asyncio.create_task(api.service.update_account_state_loop() if scheduled else refresh(api))
    await slow.read_pause.wait()
    try:
        assert fast.reads == 1
        if delete:
            await api.service.delete_credentials(ACCOUNT, "kraken")
        else:
            fast.balances["USD"] = Decimal(11)
            assert (await refresh(api, ["kraken"]))[ACCOUNT]["kraken"][0]["units"] == 11
    finally:
        slow.read_pause.release.set()
        if scheduled:
            try:
                await asyncio.wait_for(api.service.db_manager.done.wait(), timeout=3)
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        else:
            await task
            await api.service.dump_account_state()

    for state in (api.service.accounts_state[ACCOUNT],
                  {name: rows for (_, name), rows in api.service.db_manager.saved.items()}):
        assert state["mexc"][0]["value"] == 8
        if delete:
            assert "kraken" not in state
        else:
            assert state["kraken"][0]["value"] == 11


@pytest.mark.asyncio
@pytest.mark.parametrize("meanwhile", ["read", "failed read", "changed key", "deleted key"])
async def test_a_refresh_during_the_writing_leaves_no_connector_out_but_a_changed_key_does(api, monkeypatch, meanwhile):
    api.active["kraken"], api.active["mexc"] = Exchange(6), Exchange(8)
    api.exchanges["fake-new"] = Exchange(19)
    await refresh(api)
    history, pause = api.service.db_manager, Pause()
    save = history.save_account_state

    async def save_slowly(account, name, rows, timestamp):
        await save(account, name, rows, timestamp)
        if not pause.entered.is_set():
            await pause()

    monkeypatch.setattr(history, "save_account_state", save_slowly)
    writing = asyncio.create_task(api.service.dump_account_state())
    await pause.wait()
    try:
        first, = {name for _, name in history.saved}
        other, = {"kraken", "mexc"} - {first}
        if meanwhile == "changed key":
            await asyncio.wait_for(replace(api, other, "fake-new"), timeout=3)
        elif meanwhile == "deleted key":
            await api.service.delete_credentials(ACCOUNT, other)
        else:
            api.active[other].failure = OSError("fake read failure") if meanwhile == "failed read" else None
            await refresh(api, [other])
    finally:
        pause.release.set()
        await writing
    assert (ACCOUNT, first) in history.saved
    assert ((ACCOUNT, other) in history.saved) is ("read" in meanwhile)


def holding(token, units, price):
    return {"token": token, "units": units, "available_units": units, "price": price, "value": units * price}


def post(api, path, question):
    response = api.client.post(path, json=question)
    assert response.status_code == 200, response.text
    return response.json()


def test_multi_account_and_repeated_filters_sum_each_holding_once(api):
    api.service.accounts_state = {
        ACCOUNT: {"kraken": [holding("BTC", 2, 4)], "mexc": [holding("USD", 5, 1)]},
        "fake_second": {"kraken": [holding("BTC", 3, 4), holding("ETH", 1, 5)]},
        "fake_other": {"kraken": [holding("BTC", 999, 4)]},
    }
    path = "/portfolio/distribution"
    filters = {"account_names": [ACCOUNT, "fake_second", ACCOUNT]}
    all_coins = post(api, path, filters)
    assert all_coins["total_portfolio_value"] == all_coins["total_value"] == 30
    assert all_coins["tokens"]["BTC"]["value"] == 20
    assert all_coins["token_count"] == 3
    assert set(all_coins["accounts"]) == {ACCOUNT, "fake_second"}
    assert "@incomplete" not in all_coins
    repeated = post(api, path, {"account_names": [ACCOUNT, ACCOUNT]})
    assert repeated["total_value"] == repeated["total_portfolio_value"] == 13
    assert repeated["tokens"]["BTC"]["value"] == 8
    filters["connector_names"] = ["kraken", "kraken"]
    selected = post(api, path, filters)
    assert selected["total_portfolio_value"] == 25 and selected["token_count"] == 2
    btc, eth = selected["distribution"]
    assert (btc["total_value"], btc["total_units"], btc["percentage"]) == (20, 5, 80)
    assert btc["accounts"][ACCOUNT]["connectors"]["kraken"] == {"units": 2, "value": 8}
    assert eth["percentage"] == 20
    filters["account_names"] = [ACCOUNT]
    assert post(api, path, filters)["total_portfolio_value"] == 8


def test_incomplete_totals_are_visible_on_the_wire_and_respect_filters(api):
    # A key exists even though startup never registered a connector.
    api.files.update(webull="fake-offline", crypto_com="fake-online")
    api.service.accounts_state[ACCOUNT] = {
        "crypto_com": [holding("SOL", 3, 0), holding("USD", 7, 1)],
        "kraken": [holding("BTC", 9, 0)],
    }
    past = {"timestamp": "2026-01-01T00:00:00Z",
            "state": {ACCOUNT: {"webull": [holding("ETH", 2, 0)], "kraken": [holding("BTC", 9, 0)]}}}
    api.service.load_account_state_history = AsyncMock(return_value=([past], "fake-cursor", True))
    filters = {"account_names": [ACCOUNT], "connector_names": ["webull", "crypto_com", "crypto_com"]}
    gaps = {
        "missing_balances": [{"account_name": ACCOUNT, "connector_name": "webull"}],
        "unpriced_tokens": [{"account_name": ACCOUNT, "connector_name": "crypto_com", "token": "SOL"}],
    }
    state = post(api, "/portfolio/state", filters)
    distribution = post(api, "/portfolio/distribution", filters)
    page = post(api, "/portfolio/history", filters)
    assert state["@incomplete"] == distribution["@incomplete"] == page["@incomplete"] == gaps
    assert set(state[ACCOUNT]) == {"crypto_com"} and state[ACCOUNT]["crypto_com"][0]["units"] == 3
    assert distribution["total_portfolio_value"] == 7
    assert page["pagination"]["next_cursor"] == "fake-cursor" and page["pagination"]["has_more"]
    assert page["data"][0]["@incomplete"] == {
        "unpriced_tokens": [{"account_name": ACCOUNT, "connector_name": "webull", "token": "ETH"}],
    }
    assert set(page["data"][0]["state"][ACCOUNT]) == {"webull"}
    assert "kraken" in past["state"][ACCOUNT] and "@incomplete" not in api.service.accounts_state
    api.service.accounts_state[ACCOUNT]["webull"] = []  # successful read of an empty account
    api.service.accounts_state[ACCOUNT]["crypto_com"] = [holding("SOL", 3, 4)]
    assert "@incomplete" not in post(api, "/portfolio/state", filters)


def test_history_does_not_infer_failures_from_empty_or_later_accounts(api):
    api.files.update(webull="fake-empty", crypto_com="fake-later")
    api.service.accounts_state[ACCOUNT] = {"webull": [], "kraken": [holding("USD", 4, 1)]}
    past = {"timestamp": "2026-01-01T00:00:00Z", "state": {ACCOUNT: {"kraken": [holding("USD", 4, 1)]}}}
    api.service.load_account_state_history = AsyncMock(return_value=([past], None, False))
    page = post(api, "/portfolio/history", {})
    assert page["@incomplete"] == {
        "missing_balances": [{"account_name": ACCOUNT, "connector_name": "crypto_com"}],
        "unpriced_tokens": [],
    }
    assert "@incomplete" not in page["data"][0]
    api.service.accounts_state[ACCOUNT]["crypto_com"] = [holding("USD", 1, 1)]
    complete = post(api, "/portfolio/history", {})
    assert "@incomplete" not in complete and complete["data"] == page["data"]


@pytest.mark.asyncio
async def test_account_distribution_omits_retired_rows_and_reports_both_gaps(api):
    api.files["webull"] = "fake-valid"
    api.active["webull"] = Exchange(11)
    await refresh(api)
    path = "/portfolio/accounts-distribution"
    complete = api.client.get(path).json()
    assert complete["total_portfolio_value"] == 11 and "@incomplete" not in complete
    await api.registry.stop_trading_connector(ACCOUNT, "webull")
    api.service.accounts_state[ACCOUNT]["kraken"] = [holding("USD", 5, 1), holding("SOL", 3, 0)]
    response = api.client.get(path)
    assert response.status_code == 200
    result = response.json()
    assert result["total_portfolio_value"] == 5 and result["account_count"] == 1
    assert result["distribution"][0]["connectors"] == {"kraken": {"value": 5, "percentage": 100}}
    assert result["@incomplete"] == {
        "missing_balances": [{"account_name": ACCOUNT, "connector_name": "webull"}],
        "unpriced_tokens": [{"account_name": ACCOUNT, "connector_name": "kraken", "token": "SOL"}],
    }


@pytest.mark.asyncio
async def test_failed_reads_and_recovery_report_missing_even_for_cached_balances(api):
    for name in ("kraken", "webull"):
        api.active[name] = Exchange(5)
        api.active[name].failure = OSError("fake failure")
    response = await refresh(api)
    assert set(response[ACCOUNT]) == {"kraken"}
    assert [row["connector_name"] for row in response["@incomplete"]["missing_balances"]] == ["kraken", "webull"]
    for exchange in api.active.values():
        exchange.failure = None
    assert "@incomplete" not in await refresh(api)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["robinhood", "webull", "crypto_com"])
async def test_ticker_expires_while_another_coin_is_quoted(api, monkeypatch, name):
    now = 1000.0
    clock = SimpleNamespace(time=lambda: now, monotonic=lambda: now)
    monkeypatch.setattr("services.accounts_service.time", clock)
    monkeypatch.setattr("services.market_data_service.time", clock)
    api.active[name] = exchange = Exchange()
    exchange.balances = {"BTC": Decimal(2), "ETH": Decimal(3)}
    api.service._market_data_service._tickers[name] = {
        PAIR: Ticker(price=Decimal(10), timestamp=now - PUBLISHED_PRICE_MAX_AGE + 1,
                     max_age=PUBLISHED_PRICE_MAX_AGE)}

    async def prices(trading_pairs):
        nonlocal now
        assert trading_pairs == ["ETH-USD"]
        now += 2
        return {"ETH-USD": (Decimal(5), 0)}

    exchange.get_fresh_mid_prices = prices
    rows = await api.service._get_connector_tokens_info(exchange, name)
    assert [(row["price"], row["value"]) for row in rows] == [(0, 0), (5, 15)]


@pytest.mark.asyncio
@pytest.mark.parametrize("newer_refresh", [False, True])
async def test_mid_price_expires_while_waiting_for_another_exchange(api, monkeypatch, newer_refresh):
    now = 1000.0
    monkeypatch.setattr("services.accounts_service.time", SimpleNamespace(time=lambda: now, monotonic=lambda: now))
    api.active["crypto_com"] = fast = Exchange()
    fast.balances = {"BTC": Decimal(2)}
    fast.get_fresh_mid_prices = AsyncMock(return_value={PAIR: (Decimal(7), PUBLISHED_PRICE_MAX_AGE - 1)})
    api.active["kraken"] = slow = Exchange(8)
    slow.read_pause = Pause()
    ready = asyncio.Event()

    def available(token):
        ready.set()
        return fast.balances[token]

    fast.get_available_balance = available
    task = asyncio.create_task(refresh(api))
    try:
        await asyncio.wait_for(ready.wait(), timeout=3)
        assert api.service.accounts_state[ACCOUNT]["crypto_com"][0]["value"] == 14
        if newer_refresh:
            fast.balances["BTC"] = Decimal(5)
            newer = await refresh(api, ["crypto_com"])
            assert newer[ACCOUNT]["crypto_com"][0]["value"] == 35
        now += 2
    finally:
        slow.read_pause.release.set()
        answer = await task
    balance = answer[ACCOUNT]["crypto_com"][0]
    assert balance["units"] == (5 if newer_refresh else 2)
    assert balance["price"] == balance["value"] == 0
    assert answer["@incomplete"]["unpriced_tokens"][0]["token"] == "BTC"
    if newer_refresh:
        assert newer[ACCOUNT]["crypto_com"][0]["value"] == 35


@pytest.mark.asyncio
async def test_same_millisecond_commands_receive_only_their_own_replies(monkeypatch):
    monkeypatch.setattr(mqtt_manager, "time", SimpleNamespace(time=lambda: 1234.0))
    manager = mqtt_manager.MQTTManager("fake-broker", 0, "", "")
    sent = {}
    published = asyncio.Event()

    async def publish(topic, payload, qos):
        sent[topic.split("/")[1]] = json.loads(payload)["header"]
        if len(sent) == 3:
            published.set()

    manager._client = SimpleNamespace(publish=publish)
    manager._connected = True
    commands = [manager.publish_command_and_wait("fake-a", "history", {}, timeout=3),
                manager.publish_command_and_wait("fake-b", "history", {}, timeout=3),
                manager.publish_command_with_ack("fake-c", "status", {}, timeout=3)]
    pending = asyncio.gather(*commands)
    await asyncio.wait_for(published.wait(), timeout=2)
    for bot in ("fake-c", "fake-b", "fake-a"):
        msg = SimpleNamespace(payload=json.dumps({"from": bot}).encode())
        await manager._handle_rpc_response(sent[bot]["reply_to"], msg)
    results = await pending
    assert results == [{"from": "fake-a"}, {"from": "fake-b"},
                       {"published": True, "response": {"from": "fake-c"}}]
    assert await manager.publish_command("fake-d", "status", {})
    assert await manager.publish_command("fake-e", "status", {})
    assert len({header["msg_id"] for header in sent.values()}) == 5
    assert len({header["reply_to"] for header in sent.values()}) == 5
    assert not manager._pending_responses


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_read", ["name", "config"])
async def test_unreadable_file_is_isolated_on_login_and_parallel_start(monkeypatch, caplog, failed_read):
    files = SimpleNamespace(base_path="fake-root", list_folders=lambda directory: ["master_account"],
                            list_files=lambda directory: ["webull.yml", "kraken.yml"])
    monkeypatch.setattr(security, "fs_util", files)
    monkeypatch.setattr(unified_connector_service, "fs_util", files)
    monkeypatch.setattr(BackendAPISecurity, "_secure_configs", {"webull": object()})
    monkeypatch.setattr(BackendAPISecurity, "_decryption_done", asyncio.Event())
    monkeypatch.setattr(BackendAPISecurity, "unreadable_credentials", set())
    monkeypatch.setattr(BackendAPISecurity, "validate_password", staticmethod(lambda manager: True))
    monkeypatch.setattr(Security, "secrets_manager", None)
    monkeypatch.setattr(BackendAPISecurity, "secrets_manager", None)
    built = []
    broken = True

    def load(path, read):
        if path.stem == "webull" and broken and read == failed_read:
            raise ValueError("fake-private-document")
        return path.stem

    def factory(name):
        built.append(name)
        return Exchange

    # Both the engine's connector name lookup and the config loader read YAML.
    # Keep both reads on the same in-memory files.
    monkeypatch.setattr(security, "connector_name_from_file", lambda path: load(path, "name"))
    monkeypatch.setattr(BackendAPISecurity, "load_connector_config_map_from_file",
                        staticmethod(lambda path: load(path, "config")))
    monkeypatch.setattr(BackendAPISecurity, "api_keys", staticmethod(lambda name: {}))
    monkeypatch.setattr(unified_connector_service, "get_connector_class", factory)
    settings = {name: SimpleNamespace(conn_init_parameters=lambda **kwargs: {}) for name in ("webull", "kraken")}
    monkeypatch.setattr(unified_connector_service.AllConnectorSettings, "get_connector_settings", lambda: settings)
    registry = UnifiedConnectorService(secrets_manager=None)
    with caplog.at_level(logging.WARNING):
        assert BackendAPISecurity.login_account("master_account", None)
        assert BackendAPISecurity._decryption_done.is_set()
        assert BackendAPISecurity._secure_configs == {"kraken": "kraken"}
        await registry.initialize_all_trading_connectors()
    assert built == ["kraken"] and registry.list_account_connectors("master_account") == ["kraken"]
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert len(errors) == 1 and "webull" in errors[0].getMessage()
    assert "fake-private-document" not in caplog.text
    broken = False
    await registry.get_trading_connector("master_account", "webull")
    assert built == ["kraken", "webull"]


@pytest.mark.asyncio
async def test_undecodable_file_survives_failed_repair_then_can_be_replaced(api, tmp_path, monkeypatch, caplog):
    path = tmp_path / "credentials" / ACCOUNT / "connectors" / "webull.yml"
    path.parent.mkdir(parents=True)
    damaged = b"\xff\x00fake-damaged-document"
    path.write_bytes(damaged)
    monkeypatch.setattr(fs_util, "base_path", str(tmp_path))
    monkeypatch.setattr(accounts_service, "fs_util", fs_util)
    monkeypatch.setattr(unified_connector_service, "fs_util", fs_util)
    monkeypatch.setattr(unified_connector_service, "BackendAPISecurity", BackendAPISecurity)
    monkeypatch.setattr(BackendAPISecurity, "validate_password", staticmethod(lambda manager: True))
    monkeypatch.setattr(BackendAPISecurity, "_secure_configs", {})
    monkeypatch.setattr(BackendAPISecurity, "_decryption_done", asyncio.Event())
    monkeypatch.setattr(BackendAPISecurity, "unreadable_credentials", set())
    monkeypatch.setattr(Security, "secrets_manager", None)
    monkeypatch.setattr(BackendAPISecurity, "secrets_manager", None)
    monkeypatch.setattr(security, "update_connector_hb_config", lambda config: None)

    class FakeConfig:
        def __init__(self, name):
            self.connector = name

        def generate_yml_output_str_with_comments(self):
            return f"connector: {self.connector}\nfake_key: {self.fake_key}\n"

    monkeypatch.setattr(unified_connector_service, "HummingbotAPIConfigAdapter", FakeConfig)
    monkeypatch.setattr(BackendAPISecurity, "load_connector_config_map_from_file",
                        staticmethod(lambda file: security.read_yml_file(file)["fake_key"]))

    def create(account, name):
        assert BackendAPISecurity.login_account(account, None)
        return api.exchanges[BackendAPISecurity._secure_configs[name]]

    api.registry._create_trading_connector = create
    api.exchanges["fake-refused"] = refused = Exchange()
    refused.failure = ValueError("fake refusal")
    api.exchanges["fake-repaired"] = repaired = Exchange(8)
    assert BackendAPISecurity.login_account(ACCOUNT, None)
    assert (ACCOUNT, "webull") in BackendAPISecurity.unreadable_credentials
    with pytest.raises(ValueError, match="fake refusal"):
        await replace(api, "webull", "fake-refused")
    assert path.read_bytes() == damaged
    await replace(api, "webull", "fake-repaired")
    assert security.read_yml_file(path)["fake_key"] == "fake-repaired"
    assert (ACCOUNT, "webull") not in BackendAPISecurity.unreadable_credentials
    assert api.active["webull"] is repaired and repaired.running
    assert api.service.get_accounts_state()[ACCOUNT]["webull"][0]["value"] == 8
    assert "fake-damaged-document" not in caplog.text


def book():
    result = OrderBook()
    result.apply_snapshot(
        [OrderBookRow(10, 2, 1), OrderBookRow(9, 3, 1)],
        [OrderBookRow(11, 2, 1), OrderBookRow(12, 3, 1)], 1)
    return SimpleNamespace(order_books={PAIR: result}, stop=lambda: None)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["crypto_com", "kraken"])
async def test_book_change_ends_only_the_affected_subscription_with_an_error(api, name):
    api.active[name] = old = Exchange()
    old.order_book_tracker = book()
    api.exchanges["fake-new"] = Exchange(5)
    manager = WebSocketManager(api.service._market_data_service)
    messages = asyncio.Queue()
    socket = SimpleNamespace(send_json=messages.put)
    try:
        await manager.handle_subscribe("fake-client", socket, {
            "connector": name, "trading_pair": PAIR, "type": "order_book", "update_interval": 0.25})
        confirmation = await asyncio.wait_for(messages.get(), timeout=3)
        sub_id = confirmation["subscription_id"]
        assert confirmation["type"] == "subscribed"
        assert (await asyncio.wait_for(messages.get(), timeout=3))["type"] == "order_book"
        await replace(api, name, "fake-new")
        frame = await asyncio.wait_for(messages.get(), timeout=3)
        assert frame["type"] == "error" and frame["subscription_id"] == sub_id
        assert "subscribe" in frame["message"] and "fake-new" not in frame["message"]
        assert sub_id not in manager._connections["fake-client"]
    finally:
        manager.shutdown()


@pytest.mark.asyncio
async def test_idle_trade_subscription_reports_key_change_and_detaches_from_original_book(api):
    api.active["kraken"] = old = Exchange()
    old.order_book_tracker = book()
    listeners = []
    old.order_book_tracker.order_books[PAIR] = SimpleNamespace(
        snapshot=old.order_book_tracker.order_books[PAIR].snapshot,
        add_listener=lambda tag, listener: listeners.append((tag, listener)),
        remove_listener=lambda tag, listener: listeners.remove((tag, listener)),
    )
    api.exchanges["fake-new"] = new = Exchange(5)
    new.order_book_tracker = book()
    manager = WebSocketManager(api.service._market_data_service)
    messages = asyncio.Queue()
    try:
        await manager.handle_subscribe("fake-client", SimpleNamespace(send_json=messages.put), {
            "connector": "kraken", "trading_pair": PAIR, "type": "trades", "update_interval": 0.25})
        confirmation = await asyncio.wait_for(messages.get(), timeout=3)
        assert confirmation["type"] == "subscribed" and len(listeners) == 1
        sub_id = confirmation["subscription_id"]
        await replace(api, "kraken", "fake-new")
        frame = await asyncio.wait_for(messages.get(), timeout=3)
        assert frame["type"] == "error" and frame["subscription_id"] == sub_id
        assert "subscribe" in frame["message"] and "fake-new" not in frame["message"]
        assert not listeners and sub_id not in manager._connections["fake-client"]
    finally:
        manager.shutdown()


@pytest.mark.parametrize("buy,price,quote_total", [(True, 12, 58), (False, 9, 47)])
def test_both_quote_volume_routes_use_depth_in_quote_units(api, buy, price, quote_total):
    api.active["crypto_com"] = exchange = Exchange()
    exchange.order_book_tracker = book()
    common = {"connector_name": "crypto_com", "trading_pair": PAIR, "is_buy": buy}
    path = "/market-data/order-book/"
    by_volume = post(api, path + "price-for-quote-volume", {**common, "quote_volume": 25})
    assert by_volume["query_volume"] == 25 and by_volume["result_price"] == price
    by_price = post(api, path + "quote-volume-for-price", {**common, "price": price})
    assert by_price["query_price"] == price and by_price["result_quote_volume"] == quote_total
    empty = post(api, path + "quote-volume-for-price", {**common, "price": 10 if buy else 11})
    assert empty["result_quote_volume"] == 0
