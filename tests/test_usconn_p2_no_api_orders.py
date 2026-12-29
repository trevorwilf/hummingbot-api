"""The process of this API places no order on robinhood, webull or crypto_com. Only a bot does.

The engine may not have these connectors, so the connectors here are fakes that note every order. The routers, the
services, the trading interface and the order executor of the engine are the real ones. Amounts and prices are made up.
"""
from decimal import Decimal
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.strategy_v2.executors.order_executor.data_types import ExecutionStrategy, OrderExecutorConfig
from hummingbot.strategy_v2.executors.order_executor.order_executor import OrderExecutor

from deps import get_accounts_service, get_connector_service, get_database_manager, get_executor_service
from routers import connectors, executors, portfolio, trading
from services.accounts_service import AccountsService
from services.executor_service import ExecutorService
from services.market_data_service import MarketDataService
from services.trading_service import TradingService

ACCOUNT = "master_account"
PAIR = "BTC-USD"
REFUSED = ["robinhood", "webull", "crypto_com"]
REFUSAL = ("Orders on this exchange are placed only by a bot of the stack, because an order is saved before it is sent "
           "and the API process has no order store of its own.")


class FakeConnector:
    """Takes every order it is given and notes it."""

    def __init__(self):
        self.orders = []
        self.in_flight_orders = {}
        self.trading_rules = {
            PAIR: TradingRule(PAIR, min_order_size=Decimal("0.001"), min_notional_size=Decimal("1"))}
        self._trading_pairs = []
        self.balances = {}  # token: (total, available), empty until somebody asks the exchange

    def supported_order_types(self):
        return [OrderType.LIMIT]

    async def _update_balances(self):
        self.balances = {"BTC": (Decimal("0.5"), Decimal("0.4"))}

    def get_all_balances(self):
        return {token: total for token, (total, _) in self.balances.items()}

    def get_available_balance(self, token):
        return self.balances[token][1]

    async def get_fresh_mid_prices(self, trading_pairs):
        """The way in which the API asks a polled connector for prices: the price and its age."""
        return {pair: (Decimal("60000"), 1.0) for pair in trading_pairs if pair == PAIR}

    def quantize_order_amount(self, trading_pair, amount):
        return amount

    def quantize_order_price(self, trading_pair, price):
        return price

    def buy(self, trading_pair, amount, order_type, price, position_action):
        return self._note("BUY", trading_pair, amount, order_type, price)

    def sell(self, trading_pair, amount, order_type, price, position_action):
        return self._note("SELL", trading_pair, amount, order_type, price)

    def _note(self, *order):
        self.orders.append(order)
        return f"order-{len(self.orders)}"


class FakeConnectorService:
    """One account. All its connectors are loaded, so nothing but the refusal keeps an order from them."""

    def __init__(self):
        self.connectors = {name: FakeConnector() for name in [*REFUSED, "kraken", "mexc"]}
        self.handed_out = []
        self.looked_through = []  # the account, each time somebody asks for its loaded connectors

    async def get_trading_connector(self, account_name, connector_name):
        self.handed_out.append(connector_name)
        return self.connectors[connector_name]

    def get_account_connectors(self, account_name):
        self.looked_through.append(account_name)
        return self.connectors

    def get_all_trading_connectors(self):
        return {ACCOUNT: self.connectors}

    def get_best_connector_for_market(self, connector_name, account_name=None):
        return self.connectors[connector_name]

    def is_gateway_connector(self, connector):
        return False

    def orders(self):
        return {name: connector.orders for name, connector in self.connectors.items() if connector.orders}


class FakeMarketData:
    async def initialize_order_book(self, connector_name, trading_pair, account_name, timeout):
        return True


class OrderAtOnce(OrderExecutor):
    """The order executor of the engine. It places its order when it is started instead of in a loop of its own."""

    def start(self):
        self.place_order(
            connector_name=self.config.connector_name,
            trading_pair=self.config.trading_pair,
            order_type=OrderType.LIMIT,
            side=self.config.side,
            amount=self.config.amount,
            price=self.config.price,
        )


@pytest.fixture
def api(monkeypatch):
    connector_service = FakeConnectorService()
    trading_service = TradingService(connector_service, FakeMarketData())
    accounts_service = AccountsService.__new__(AccountsService)
    accounts_service._connector_service = connector_service
    accounts_service._market_data_service = MarketDataService(connector_service=connector_service)
    accounts_service.accounts_state = {}
    accounts_service.default_quote = "USDT"
    accounts_service._last_known_prices = {}
    accounts_service.list_accounts = lambda: [ACCOUNT]
    monkeypatch.setitem(ExecutorService.EXECUTOR_REGISTRY, "order_executor", (OrderAtOnce, OrderExecutorConfig))
    executor_service = ExecutorService(trading_service, db_manager=None)

    app = FastAPI()
    app.include_router(trading.router)
    app.include_router(executors.router)
    app.include_router(portfolio.router)
    app.include_router(connectors.router)
    app.state.market_data_service = accounts_service._market_data_service
    app.dependency_overrides[get_accounts_service] = lambda: accounts_service
    app.dependency_overrides[get_connector_service] = lambda: connector_service
    app.dependency_overrides[get_database_manager] = lambda: None  # only used with an Idempotency-Key
    app.dependency_overrides[get_executor_service] = lambda: executor_service
    yield SimpleNamespace(
        client=TestClient(app),
        connectors=connector_service,
        interface=trading_service.get_trading_interface(ACCOUNT),
        executors=executor_service,
    )
    executor_service._log_capture.uninstall()


def trade(connector_name, side):
    return {"account_name": ACCOUNT, "connector_name": connector_name, "trading_pair": PAIR, "trade_type": side,
            "amount": "0.5", "order_type": "LIMIT", "price": "60000"}


def order_executor(connector_name, side):
    return {"type": "order_executor", "connector_name": connector_name, "trading_pair": PAIR,
            "side": TradeType[side].value, "amount": "0.5", "price": "60000",
            "execution_strategy": ExecutionStrategy.LIMIT.value}


def two_markets(executor_type, buying, selling):
    config = {"type": executor_type, "order_amount": "0.5", "min_profitability": "0.01",
              "buying_market": {"connector_name": buying, "trading_pair": PAIR},
              "selling_market": {"connector_name": selling, "trading_pair": PAIR}}
    if executor_type == "xemm_executor":
        config.update(maker_side=TradeType.BUY.value, target_profitability="0.02", max_profitability="0.03")
    return config


def the_order(side):
    return (side, PAIR, Decimal("0.5"), OrderType.LIMIT, Decimal("60000"))


def assert_refused_before_a_connector_was_touched(api, response):
    assert (response.status_code, response.json()) == (400, {"detail": REFUSAL})
    assert api.connectors.handed_out == []
    assert api.connectors.looked_through == []
    assert api.connectors.orders() == {}


# ==================== Trade route ====================

@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("connector_name", REFUSED)
def test_the_trade_route_refuses(api, connector_name, side):
    response = api.client.post("/trading/orders", json=trade(connector_name, side))
    assert_refused_before_a_connector_was_touched(api, response)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_the_trade_route_serves_kraken_as_before(api, side):
    response = api.client.post("/trading/orders", json=trade("kraken", side))
    assert response.status_code == 201, response.text
    assert response.json()["order_id"] == "order-1"
    assert api.connectors.orders() == {"kraken": [the_order(side)]}


# ==================== Executor route ====================

@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("connector_name", REFUSED)
def test_the_executor_route_refuses(api, connector_name, side):
    response = api.client.post("/executors/", json={"executor_config": order_executor(connector_name, side)})
    assert_refused_before_a_connector_was_touched(api, response)
    assert api.executors._active_executors == {}


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_the_executor_route_serves_kraken_as_before(api, side):
    response = api.client.post("/executors/", json={"executor_config": order_executor("kraken", side)})
    assert response.status_code == 201, response.text
    assert list(api.executors._active_executors) == [response.json()["executor_id"]]
    assert api.connectors.orders() == {"kraken": [the_order(side)]}


@pytest.fixture
def made(monkeypatch):
    """Stands in for the executors with two markets and lists the exchanges of those that were made."""
    made = []

    class Noted:
        is_closed = False
        status = SimpleNamespace(name="RUNNING")

        def __init__(self, strategy, config, update_interval, max_retries):
            made.append((config.buying_market.connector_name, config.selling_market.connector_name))

        def start(self):
            pass

    for executor_type in ("arbitrage_executor", "xemm_executor"):
        _, config_class = ExecutorService.EXECUTOR_REGISTRY[executor_type]
        monkeypatch.setitem(ExecutorService.EXECUTOR_REGISTRY, executor_type, (Noted, config_class))
    return made


@pytest.mark.parametrize("connector_name", REFUSED)
@pytest.mark.parametrize("executor_type", ["arbitrage_executor", "xemm_executor"])
def test_an_executor_with_one_of_them_as_either_market_is_refused(api, made, executor_type, connector_name):
    for markets in (("kraken", connector_name), (connector_name, "kraken")):
        response = api.client.post("/executors/", json={"executor_config": two_markets(executor_type, *markets)})
        assert_refused_before_a_connector_was_touched(api, response)
    assert made == []


@pytest.mark.parametrize("executor_type", ["arbitrage_executor", "xemm_executor"])
async def test_an_executor_with_two_other_markets_is_made_as_before(api, made, executor_type):
    created = await api.executors.create_executor(two_markets(executor_type, "kraken", "mexc"))
    assert created["status"] == "RUNNING"
    assert made == [("kraken", "mexc")]


def with_kraken_to_prepare(config):
    """The service prepares the market that the top level of a configuration names. Two markets alone name none."""
    return {**config, "connector_name": "kraken", "trading_pair": PAIR}


@pytest.mark.parametrize("connector_name", REFUSED)
@pytest.mark.parametrize("executor_type", ["arbitrage_executor", "xemm_executor"])
def test_kraken_is_not_prepared_for_an_executor_that_is_refused(api, made, executor_type, connector_name):
    for markets in (("kraken", connector_name), (connector_name, "kraken")):
        config = with_kraken_to_prepare(two_markets(executor_type, *markets))
        response = api.client.post("/executors/", json={"executor_config": config})
        assert_refused_before_a_connector_was_touched(api, response)
    assert made == []


@pytest.mark.parametrize("executor_type", ["arbitrage_executor", "xemm_executor"])
async def test_kraken_is_prepared_for_an_executor_that_is_not_refused(api, made, executor_type):
    """The counterpart of the test above: this form of a configuration does reach the preparation."""
    await api.executors.create_executor(with_kraken_to_prepare(two_markets(executor_type, "kraken", "mexc")))
    assert api.connectors.handed_out == ["kraken"]
    assert made == [("kraken", "mexc")]


def test_a_name_the_executor_has_no_field_for_is_refused_too(api, made):
    """The service would load this connector to prepare its market, whatever the executor does with the name."""
    config = {**two_markets("xemm_executor", "kraken", "mexc"), "connector_name": "webull", "trading_pair": PAIR}
    response = api.client.post("/executors/", json={"executor_config": config})
    assert_refused_before_a_connector_was_touched(api, response)
    assert made == []


def test_a_name_that_only_the_typed_configuration_has_is_refused_too(api, monkeypatch):
    class WebullByDefault(OrderExecutorConfig):
        connector_name: str = "webull"

    monkeypatch.setitem(ExecutorService.EXECUTOR_REGISTRY, "order_executor", (OrderAtOnce, WebullByDefault))
    config = order_executor("webull", "BUY")
    del config["connector_name"]
    response = api.client.post("/executors/", json={"executor_config": config})
    assert_refused_before_a_connector_was_touched(api, response)
    assert api.executors._active_executors == {}


# ==================== Trading interface, the last line of defence ====================

@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("connector_name", REFUSED)
def test_an_order_executor_asked_for_directly_is_refused(api, connector_name, side):
    """Made without the service, on a connector that is loaded and would take the order."""
    config = OrderExecutorConfig(timestamp=1.0, **order_executor(connector_name, side))
    executor = OrderAtOnce(strategy=api.interface, config=config)

    with pytest.raises(HTTPException) as refusal:
        executor.start()

    assert (refusal.value.status_code, refusal.value.detail) == (400, REFUSAL)
    assert api.connectors.orders() == {}


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_an_order_executor_asked_for_directly_reaches_kraken_as_before(api, side):
    config = OrderExecutorConfig(timestamp=1.0, **order_executor("kraken", side))
    OrderAtOnce(strategy=api.interface, config=config).start()
    assert api.connectors.orders() == {"kraken": [the_order(side)]}


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_the_trading_interface_refuses_before_it_looks_for_the_connector(api, side):
    api.connectors.connectors.clear()
    place = getattr(api.interface, side)
    for connector_name in REFUSED:
        with pytest.raises(HTTPException) as refusal:
            place(connector_name, PAIR, Decimal("0.5"), OrderType.LIMIT, Decimal("60000"))
        assert refusal.value.detail == REFUSAL
        assert api.connectors.looked_through == []
    with pytest.raises(ValueError, match="Connector kraken not loaded"):
        place("kraken", PAIR, Decimal("0.5"), OrderType.LIMIT, Decimal("60000"))
    assert api.connectors.looked_through == [ACCOUNT]


# ==================== What stays possible ====================

@pytest.mark.parametrize("connector_name", REFUSED)
def test_open_orders_can_still_be_read(api, connector_name):
    api.connectors.connectors[connector_name].in_flight_orders["made-up-order"] = InFlightOrder(
        client_order_id="made-up-order",
        trading_pair=PAIR,
        order_type=OrderType.LIMIT,
        trade_type=TradeType.BUY,
        amount=Decimal("0.5"),
        creation_timestamp=1.0,
        price=Decimal("60000"),
        exchange_order_id="made-up-exchange-order",
        initial_state=OrderState.OPEN,
    )

    response = api.client.post("/trading/orders/active", json={"connector_names": [connector_name]})

    assert response.status_code == 200, response.text
    assert [(order["order_id"], order["connector_name"]) for order in response.json()["data"]] == [
        ("made-up-order", connector_name)]
    assert [order.client_order_id for order in api.interface.get_active_orders(connector_name)] == ["made-up-order"]


@pytest.mark.parametrize("connector_name", REFUSED)
def test_balances_can_still_be_read(api, connector_name):
    question = {"connector_names": [connector_name], "refresh": True, "skip_gateway": True}
    response = api.client.post("/portfolio/state", json=question)

    assert response.status_code == 200, response.text
    assert response.json() == {ACCOUNT: {connector_name: [
        {"token": "BTC", "units": 0.5, "available_units": 0.4, "price": 60000.0, "value": 30000.0}]}}
    assert api.connectors.orders() == {}


@pytest.mark.parametrize("connector_name", REFUSED)
def test_trading_rules_can_still_be_read(api, connector_name):
    response = api.client.get(f"/connectors/{connector_name}/trading-rules")

    assert response.status_code == 200, response.text
    assert {pair: (rule["min_order_size"], rule["min_notional_size"]) for pair, rule in response.json().items()} == {
        PAIR: (0.001, 1.0)}
    assert api.connectors.orders() == {}
