"""Every page and every websocket of the real application needs the login (API-2.3).

The routes are not listed here. They are walked, so a route that is added later is asked as well.
"""
import base64
import importlib.util
import logging
import re
from unittest.mock import MagicMock

import pytest
from fastapi import APIRouter, Depends, FastAPI, HTTPException, WebSocket
from fastapi.testclient import TestClient

import main
from route_walk import WEBSOCKET, FoundRoute, answers, describe, walk_routes


@pytest.fixture(autouse=True)
def real_login(monkeypatch, own_login):
    """The real check with a throwaway login, no other test's replacement of it, and empty counters before and after."""
    monkeypatch.setattr(main.app, "dependency_overrides", {})
    main._rate_limiter._requests.clear()
    yield
    main._rate_limiter._requests.clear()


def _basic(username, password):
    return {"Authorization": "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode()}


def _give_websocket_managers(app, monkeypatch):
    for manager in ("websocket_manager", "executor_ws_manager"):
        monkeypatch.setattr(app.state, manager, MagicMock(), raising=False)
    app.state.websocket_manager.generate_connection_id.return_value = "conn-1"


class TestEveryRouteNeedsTheLogin:

    @pytest.mark.parametrize("login", ["none", "wrong password", "wrong user", "not a login"])
    def test_every_route_answers_401(self, login, own_login):
        username, password = own_login
        headers = {
            "none": None,
            "wrong password": _basic(username, "not-the-password"),
            "wrong user": _basic("somebody-else", password),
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

    def test_the_root_page_answers(self, own_login):
        response = TestClient(main.app).get("/", auth=own_login)
        assert response.status_code == 200
        assert response.json() == {"name": "Hummingbot API", "version": main.VERSION, "status": "running"}

    @pytest.mark.parametrize("path", ["/ws/market-data", "/ws/executors"])
    def test_a_websocket_opens(self, path, monkeypatch, own_login):
        _give_websocket_managers(main.app, monkeypatch)
        with TestClient(main.app).websocket_connect(path, headers=_basic(*own_login)) as websocket:
            assert websocket.receive_json()["type"] == "connected"


@pytest.fixture
def debug_app(monkeypatch):
    """The application of main.py itself, run a second time under the setting."""
    monkeypatch.setattr(main.settings.security, "debug_mode", True)
    spec = importlib.util.spec_from_file_location("main_in_debug_mode", main.__file__)
    debug_main = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(debug_main)
    return debug_main.app


class TestDocumentation:
    PAGES = ("/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json")

    @pytest.mark.parametrize("path", PAGES)
    def test_it_is_off(self, path, own_login):
        assert main.debug_mode is False
        assert path not in {route.path for route in walk_routes(main.app)}
        assert TestClient(main.app).get(path, auth=own_login).status_code == 404

    def test_it_is_on_in_debug_mode(self, debug_app):
        client = TestClient(debug_app)
        for path in self.PAGES:
            assert client.get(path).status_code == 200, path
        assert "/trading/orders" in client.get("/openapi.json").json()["paths"]


class TestDebugMode:
    """The login is off, for the pages and for the websockets alike."""

    LOGINS = {"none": {}, "a wrong one": _basic("nobody", "wrong"), "not readable": {"Authorization": "Basic !!!not-base64"}}

    @pytest.mark.parametrize("login", LOGINS)
    def test_a_page_opens(self, debug_app, login, caplog):
        with caplog.at_level(logging.WARNING):
            assert TestClient(debug_app).get("/", headers=self.LOGINS[login]).status_code == 200
        assert "bypassing authentication" in caplog.text

    @pytest.mark.parametrize("path", ["/ws/market-data", "/ws/executors"])
    @pytest.mark.parametrize("login", LOGINS)
    def test_a_websocket_opens(self, debug_app, login, path, monkeypatch, caplog):
        _give_websocket_managers(debug_app, monkeypatch)
        with caplog.at_level(logging.WARNING):
            with TestClient(debug_app).websocket_connect(path, headers=dict(self.LOGINS[login])) as websocket:
                assert websocket.receive_json()["type"] == "connected"
        assert "bypassing authentication" in caplog.text


class TestStartOnTheNas:
    """The start is entered as the server enters it, through the application."""

    @pytest.fixture
    def start(self, monkeypatch):
        """Start with these settings. The step after the check and the warning, the look at the password file, ends it."""
        async def _start(**values):
            safe = {"deployment": "nas", "debug_mode": False, "username": "admin", "password": "own-login-word",
                    "config_password": "own-config-word"}
            for name, value in {**safe, **values}.items():
                monkeypatch.setattr(main.settings.security, name, value)
            monkeypatch.delenv("HBOT_API_DEPLOYMENT", raising=False)
            monkeypatch.setattr(main, "require_core_surface", MagicMock())
            monkeypatch.setattr(
                main.BackendAPISecurity, "new_password_required", MagicMock(side_effect=RuntimeError("went on")))
            async with main.app.router.lifespan_context(main.app):
                pytest.fail("the application started")

        return _start

    @staticmethod
    def _security_warnings(caplog):
        return [(record.levelno, record.getMessage()) for record in caplog.records
                if "SECURITY WARNING" in record.getMessage()]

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
    async def test_a_safe_start_goes_on_with_the_default_user_name(self, start, caplog):
        with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="went on"):
            await start()
        main.require_core_surface.assert_called_once_with()
        (level, message), = self._security_warnings(caplog)
        assert level == logging.WARNING
        assert "HBOT_API_USERNAME" in message

    @pytest.mark.asyncio
    async def test_elsewhere_the_defaults_only_warn(self, start, caplog):
        with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError, match="went on"):
            await start(deployment="", debug_mode=True, username="own-user", password="admin", config_password="a")
        (level, message), = self._security_warnings(caplog)
        assert level == logging.CRITICAL
        assert "in use for: HBOT_API_PASSWORD, HBOT_API_CONFIG_PASSWORD." in message
