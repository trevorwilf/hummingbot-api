"""The rate limiter counts by address and route, and forgets (API-2.3)."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

import main
from route_walk import WEBSOCKET, walk_routes

PLACE = ("POST", "/trading/orders")
EXECUTOR = ("POST", "/executors/")
CANCEL = ("POST", "/trading/{account_name}/{connector_name}/orders/{client_order_id}/cancel")


@pytest.fixture(autouse=True)
def empty_counters(monkeypatch):
    monkeypatch.setattr(main.app, "dependency_overrides", {})
    main._rate_limiter._requests.clear()
    yield
    main._rate_limiter._requests.clear()


@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(main, "_time", SimpleNamespace(monotonic=lambda: clock.now))
    return clock


def _counter(method, path):
    return main._rate_limit_counter({"type": "http", "method": method, "path": path, "root_path": "", "headers": []})


class TestWhatIsCountedTogether:
    """Real requests through the application. Without a login they answer 401, and they are counted."""

    def test_all_cancelling_shares_30_a_minute(self):
        client = TestClient(main.app)
        statuses = [
            client.post(f"/trading/account-{n}/connector-{n}/orders/order-{n}/cancel").status_code for n in range(31)
        ]
        assert statuses == [401] * 30 + [429]
        # Placing, every other page and every other address have counters of their own.
        assert client.post("/trading/orders").status_code == 401
        assert client.get("/").status_code == 401
        other_address = TestClient(main.app, client=("10.0.0.2", 50000))
        assert other_address.post("/trading/a/b/orders/c/cancel").status_code == 401

    def test_all_placing_shares_30_a_minute(self):
        client = TestClient(main.app)
        assert [client.post("/trading/orders").status_code for _ in range(31)] == [401] * 30 + [429]
        assert client.post("/trading/a/b/orders/c/cancel").status_code == 401

    def test_a_new_executor_counts_as_placing(self):
        """An order_executor is an order that the API places itself."""
        client = TestClient(main.app)
        assert [client.post(path).status_code for path in ("/trading/orders", "/executors/") * 15] == [401] * 30
        assert client.post("/trading/orders").status_code == 429
        assert client.post("/executors/").status_code == 429
        # Looking at the executors and stopping one places nothing.
        assert client.post("/executors/search").status_code == 401
        assert client.post("/executors/1/stop").status_code == 401

    def test_a_route_with_an_id_shares_120_a_minute(self):
        client = TestClient(main.app)
        assert [client.get(f"/purse/controller-{n}").status_code for n in range(121)] == [401] * 120 + [429]
        assert client.get("/purse/controller-1/history").status_code == 401

    def test_paths_without_a_route_share_one_counter(self):
        client = TestClient(main.app)
        assert [client.get(f"/nothing-{n}").status_code for n in range(121)] == [404] * 120 + [429]
        assert len(main._rate_limiter._requests) == 1

    def test_every_route_has_the_counter_of_its_template(self):
        """A route that the limiter does not know would be counted with the unknown paths."""
        expected, found = {}, {}
        for route in walk_routes(main.app):
            if route.method == WEBSOCKET:
                continue
            shared = {PLACE: ("place orders", 30), EXECUTOR: ("place orders", 30), CANCEL: ("cancel orders", 30)}
            expected[route] = shared.get((route.method, route.path), (route.path, 120))
            found[route] = _counter(route.method, route.url)
        assert {(route.method, route.path) for route in expected} >= {PLACE, EXECUTOR, CANCEL}
        assert found == expected

    def test_a_request_that_places_nothing_does_not_use_up_placing(self):
        """A browser's preflight, or a method that the route does not have."""
        assert _counter("OPTIONS", "/trading/orders") == ("/trading/orders", 120)
        assert _counter("GET", "/trading/orders") == ("/trading/orders", 120)


class TestWithTheLogin:
    """A login does not lift the limit, and a request over it reaches nothing that trades."""

    ORDER = {"account_name": "a", "connector_name": "c", "trading_pair": "BTC-USDT", "trade_type": "BUY", "amount": "1",
             "order_type": "LIMIT", "price": "1"}
    CREATED = {"executor_id": "1", "executor_type": "order_executor", "connector_name": "c", "trading_pair": "BTC-USDT",
               "status": "RUNNING", "created_at": "2026-01-01T00:00:00+00:00"}

    @pytest.fixture
    def services(self, monkeypatch):
        """Stand-ins behind the real routes."""
        services = SimpleNamespace(
            place_trade=AsyncMock(return_value="order-1"),
            cancel_order=AsyncMock(return_value="order-1"),
            create_executor=AsyncMock(return_value=self.CREATED),
        )
        for name in ("accounts_service", "executor_service"):
            monkeypatch.setattr(main.app.state, name, services, raising=False)
        monkeypatch.setattr(main.app.state, "db_manager", None, raising=False)  # only used with an Idempotency-Key
        return services

    def test_placing(self, services, own_login):
        client = TestClient(main.app)

        def place():
            return [client.post("/trading/orders", json=self.ORDER, auth=own_login).status_code,
                    client.post("/executors/", json={"executor_config": {"type": "order_executor"}}, auth=own_login).status_code]

        assert [status for _ in range(15) for status in place()] == [201] * 30
        assert place() == [429, 429]
        assert services.place_trade.await_count == 15
        assert services.create_executor.await_count == 15

    def test_cancelling_with_and_without_the_login_in_turn(self, services, own_login):
        client = TestClient(main.app)
        statuses = [
            client.post(f"/trading/a/c/orders/order-{n}/cancel", auth=None if n % 2 else own_login).status_code
            for n in range(32)
        ]
        assert statuses == [200, 401] * 15 + [429, 429]
        assert services.cancel_order.await_count == 15

    def test_an_ordinary_page(self, own_login):
        client = TestClient(main.app)
        assert [client.get("/", auth=own_login).status_code for _ in range(121)] == [200] * 120 + [429]


class TestTheWindow:

    def test_the_limit_holds_for_60_seconds(self, clock):
        limiter = main.SimpleRateLimiter()
        assert [limiter.check("key", 30) for _ in range(31)] == [True] * 30 + [False]
        clock.now += 59.5
        assert limiter.check("key", 30) is False
        clock.now += 0.5
        assert limiter.check("key", 30) is True

    def test_counters_older_than_the_window_are_dropped(self, clock):
        limiter = main.SimpleRateLimiter()
        for n in range(500):
            limiter.check(f"address-{n}:/")
        clock.now += 30
        limiter.check("later")
        assert len(limiter._requests) == 501
        clock.now += 31
        limiter.check("now")
        assert set(limiter._requests) == {"later", "now"}

    def test_dropping_old_counters_does_not_reset_a_full_one(self, clock):
        limiter = main.SimpleRateLimiter()
        limiter.check("old")
        clock.now += 50
        for _ in range(30):
            assert limiter.check("full", 30)
        clock.now += 11
        assert limiter.check("full", 30) is False
        assert "old" not in limiter._requests
