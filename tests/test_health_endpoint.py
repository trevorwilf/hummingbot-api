"""Tests for Fix 6: /health endpoint."""
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from route_walk import walk_routes


class _Database:
    """A database that answers, or one that raises this error."""

    def __init__(self, error=None):
        self._error = error

    @asynccontextmanager
    async def session(self):
        if self._error:
            raise self._error
        yield SimpleNamespace(execute=AsyncMock())


class TestHealthEndpoint:
    """Verify /health returns correct component status."""

    @pytest.mark.asyncio
    async def test_health_endpoint_exists(self):
        """The /health endpoint should be registered."""
        from main import app
        routes = [(route.method, route.path) for route in walk_routes(app)]
        assert ("GET", "/health") in routes, "/health endpoint not found in app routes"

    @pytest.mark.asyncio
    async def test_health_requires_the_login(self, own_login):
        """Without a login /health answers 401, the sign of life for the container's own check, and nothing else."""
        from httpx import AsyncClient, ASGITransport
        from main import app
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test"
        ) as client:
            response = await client.get("/health")
            assert response.status_code == 401
            assert "components" not in response.text
            response = await client.get("/health", auth=(own_login[0], "not-the-password"))
            assert response.status_code == 401

    @pytest.mark.asyncio
    async def test_health_returns_components(self, own_login):
        """Response should include database, mqtt, and connector_service status."""
        from httpx import AsyncClient, ASGITransport
        from main import app

        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test"
        ) as client:
            response = await client.get("/health", auth=own_login)
            data = response.json()
            assert "status" in data
            assert "components" in data
            assert "database" in data["components"]
            assert "mqtt" in data["components"]
            assert "connector_service" in data["components"]


class TestHealthStatus:
    """The answer with a login is as it was: the database alone decides between 200 and 503."""

    @pytest.fixture
    def ask(self, monkeypatch, own_login):
        from httpx import AsyncClient, ASGITransport
        from main import app

        async def _ask(database=None, mqtt_connected=True):
            monkeypatch.setattr(app.state, "db_manager", database or _Database(), raising=False)
            orchestrator = SimpleNamespace(mqtt_manager=SimpleNamespace(is_connected=mqtt_connected))
            monkeypatch.setattr(app.state, "bots_orchestrator", orchestrator, raising=False)
            monkeypatch.setattr(app.state, "connector_service", object(), raising=False)
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get("/health", auth=own_login)
            return response.status_code, response.json()

        return _ask

    @pytest.mark.asyncio
    async def test_everything_healthy_is_200(self, ask):
        assert await ask() == (200, {"status": "healthy", "components": {
            "database": {"status": "healthy"},
            "mqtt": {"status": "healthy"},
            "connector_service": {"status": "healthy"},
        }})

    @pytest.mark.asyncio
    async def test_a_database_that_does_not_answer_is_503(self, ask):
        assert await ask(database=_Database(ConnectionError("no database"))) == (503, {"status": "degraded", "components": {
            "database": {"status": "unhealthy", "error": "no database"},
            "mqtt": {"status": "healthy"},
            "connector_service": {"status": "healthy"},
        }})

    @pytest.mark.asyncio
    async def test_a_broker_that_is_away_is_named_and_stays_200(self, ask):
        assert await ask(mqtt_connected=False) == (200, {"status": "healthy", "components": {
            "database": {"status": "healthy"},
            "mqtt": {"status": "unhealthy"},
            "connector_service": {"status": "healthy"},
        }})
