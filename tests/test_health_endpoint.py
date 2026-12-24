"""Tests for Fix 6: /health endpoint."""
import pytest

from route_walk import walk_routes


def _login():
    """The login that the running application compares with."""
    import main
    return main.username, main.password


class TestHealthEndpoint:
    """Verify /health returns correct component status."""

    @pytest.mark.asyncio
    async def test_health_endpoint_exists(self):
        """The /health endpoint should be registered."""
        from main import app
        routes = [(route.method, route.path) for route in walk_routes(app)]
        assert ("GET", "/health") in routes, "/health endpoint not found in app routes"

    @pytest.mark.asyncio
    async def test_health_requires_the_login(self):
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
            username, password = _login()
            response = await client.get("/health", auth=(username, password + "x"))
            assert response.status_code == 401

    @pytest.mark.asyncio
    async def test_health_returns_components(self):
        """Response should include database, mqtt, and connector_service status."""
        from httpx import AsyncClient, ASGITransport
        from main import app

        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test"
        ) as client:
            response = await client.get("/health", auth=_login())
            data = response.json()
            assert "status" in data
            assert "components" in data
            assert "database" in data["components"]
            assert "mqtt" in data["components"]
            assert "connector_service" in data["components"]
