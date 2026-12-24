"""Every page and every websocket of the real application needs the login (API-2.3).

The routes are not listed here. They are walked, so a route that is added later is asked as well.
"""
import base64
import importlib.util
import re
from unittest.mock import MagicMock

import pytest
from fastapi import APIRouter, Depends, FastAPI, HTTPException, WebSocket
from fastapi.testclient import TestClient

import main
from route_walk import WEBSOCKET, FoundRoute, answers, describe, walk_routes


@pytest.fixture(autouse=True)
def real_login(monkeypatch):
    """No other test's replaced login, and empty counters before and after."""
    monkeypatch.setattr(main.app, "dependency_overrides", {})
    main._rate_limiter._requests.clear()
    yield
    main._rate_limiter._requests.clear()


def _basic(username, password):
    return {"Authorization": "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode()}


class TestEveryRouteNeedsTheLogin:

    @pytest.mark.parametrize("login", ["none", "wrong password", "wrong user", "not a login"])
    def test_every_route_answers_401(self, login):
        headers = {
            "none": None,
            "wrong password": _basic(main.username, main.password + "x"),
            "wrong user": _basic("x" + main.username, main.password),
            "not a login": {"Authorization": "Bearer 1"},
        }[login]

        open_routes = {route: answer for route, answer in answers(main.app, headers).items() if answer != 401}

        assert open_routes == {}

    def test_the_walk_sees_every_route(self):
        """FastAPI's own schema lists the pages with their full paths, however the routers are nested. It leaves out
        websockets and hidden pages, so those are named here."""
        found = {(route.method, re.sub(r"\{(\w+):\w+\}", r"{\1}", route.path)) for route in walk_routes(main.app)}
        schema = {(method.upper(), path) for path, item in main.app.openapi()["paths"].items() for method in item}

        assert ("POST", "/trading/orders") in schema
        assert schema - found == set()
        assert found - schema == {(WEBSOCKET, "/ws/market-data"), (WEBSOCKET, "/ws/executors")}

    def test_an_unprotected_route_is_found_wherever_it_is(self):
        """The walk and the question on an application that has every kind of gap."""
        def login():
            raise HTTPException(status_code=401)

        async def page():
            return "open"

        async def stream(websocket: WebSocket):
            await websocket.accept()

        app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
        inner = APIRouter(prefix="/inner")
        inner.add_api_route("/page/{item_id}", page, methods=["GET", "POST"])
        inner.add_api_route("/hidden", page, include_in_schema=False)
        inner.add_api_websocket_route("/ws", stream)
        middle = APIRouter()
        middle.include_router(inner, prefix="/middle")
        app.include_router(middle, prefix="/open")
        app.include_router(middle, prefix="/closed", dependencies=[Depends(login)])
        app.add_api_route("/direct", page)
        app.add_api_route("/direct-closed", page, dependencies=[Depends(login)])
        mounted = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
        mounted.add_api_route("/page", page)
        app.mount("/mounted", mounted)

        structure = "\n".join(describe(entry) for entry in (*app.routes, *middle.routes))
        nested = [("GET", "/page/{item_id}"), ("POST", "/page/{item_id}"), ("GET", "/hidden"), (WEBSOCKET, "/ws")]
        expected = {FoundRoute(method, f"/{side}/middle/inner{path}") for side in ("open", "closed") for method, path in nested}
        expected |= {FoundRoute("GET", path) for path in ("/direct", "/direct-closed", "/mounted/page")}
        assert set(walk_routes(app)) == expected, structure

        got = answers(app)
        assert {route: answer for route, answer in got.items() if route.method != WEBSOCKET} == {
            route: 401 if "closed" in route.path else 200 for route in expected if route.method != WEBSOCKET
        }
        assert got[FoundRoute(WEBSOCKET, "/open/middle/inner/ws")] == "accepted"


class TestWithTheLogin:

    def test_the_root_page_answers(self):
        response = TestClient(main.app).get("/", auth=(main.username, main.password))
        assert response.status_code == 200
        assert response.json() == {"name": "Hummingbot API", "version": main.VERSION, "status": "running"}

    @pytest.mark.parametrize("path", ["/ws/market-data", "/ws/executors"])
    def test_a_websocket_opens(self, path, monkeypatch):
        for manager in ("websocket_manager", "executor_ws_manager"):
            monkeypatch.setattr(main.app.state, manager, MagicMock(), raising=False)
        main.app.state.websocket_manager.generate_connection_id.return_value = "conn-1"
        with TestClient(main.app).websocket_connect(path, headers=_basic(main.username, main.password)) as websocket:
            assert websocket.receive_json()["type"] == "connected"


class TestDocumentation:
    PAGES = ("/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json")

    @pytest.mark.parametrize("path", PAGES)
    def test_it_is_off(self, path):
        assert main.debug_mode is False
        assert path not in {route.path for route in walk_routes(main.app)}
        assert TestClient(main.app).get(path, auth=(main.username, main.password)).status_code == 404

    def test_it_is_on_in_debug_mode(self, monkeypatch):
        """main.py itself, run a second time under the setting."""
        monkeypatch.setattr(main.settings.security, "debug_mode", True)
        spec = importlib.util.spec_from_file_location("main_in_debug_mode", main.__file__)
        debug_main = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(debug_main)
        client = TestClient(debug_main.app)

        for path in self.PAGES:
            assert client.get(path).status_code == 200, path
        assert "/trading/orders" in client.get("/openapi.json").json()["paths"]
        # The login is off there: a wrong one opens the page.
        assert client.get("/", auth=("nobody", "wrong")).status_code == 200


class TestStartOnTheNas:
    """The start is entered as the server enters it, through the application."""

    @pytest.fixture
    def start(self, monkeypatch):
        """Start with these settings; the step after the check ends the start."""
        async def _start(**values):
            safe = {"deployment": "nas", "debug_mode": False, "username": "admin", "password": "own-login-word",
                    "config_password": "own-config-word"}
            for name, value in {**safe, **values}.items():
                monkeypatch.setattr(main.settings.security, name, value)
            monkeypatch.setattr(main, "require_core_surface", MagicMock(side_effect=RuntimeError("went on")))
            async with main.app.router.lifespan_context(main.app):
                pytest.fail("the application started")

        return _start

    @pytest.mark.parametrize("values, name", [
        ({"debug_mode": True}, "HBOT_API_DEBUG_MODE"),
        ({"password": "admin"}, "HBOT_API_PASSWORD"),
        ({"config_password": "a"}, "HBOT_API_CONFIG_PASSWORD"),
    ])
    @pytest.mark.asyncio
    async def test_an_unsafe_start_is_refused_before_anything_else(self, start, values, name):
        with pytest.raises(RuntimeError, match=name):
            await start(**values)
        main.require_core_surface.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_safe_start_goes_on_with_the_default_user_name(self, start):
        with pytest.raises(RuntimeError, match="went on"):
            await start()

    @pytest.mark.asyncio
    async def test_elsewhere_the_defaults_only_warn(self, start):
        with pytest.raises(RuntimeError, match="went on"):
            await start(deployment="", debug_mode=True, password="admin", config_password="a")
