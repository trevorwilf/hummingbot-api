"""The origins that the real application of main.py admits. test/test_cors_settings.py looks at the settings alone."""
import pytest
from fastapi.testclient import TestClient

import main

DASHBOARD_AND_LOG_VIEWER = (
    "http://localhost:8501", "http://127.0.0.1:8501", "http://localhost:8080", "http://127.0.0.1:8080",
)
OTHERS = (
    "http://localhost:3000", "http://127.0.0.1:8000", "http://localhost", "https://localhost:8501", "https://evil.example.com",
)


@pytest.fixture
def client():
    main._rate_limiter._requests.clear()
    yield TestClient(main.app)
    main._rate_limiter._requests.clear()


def _preflight(client, origin):
    """What a browser asks before it sends a request with a login."""
    return client.options("/trading/orders", headers={
        "Origin": origin,
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "authorization",
    })


@pytest.mark.parametrize("origin", DASHBOARD_AND_LOG_VIEWER)
def test_the_dashboard_and_the_log_viewer_are_admitted(client, origin):
    preflight = _preflight(client, origin)
    assert preflight.status_code == 200
    assert preflight.headers["access-control-allow-origin"] == origin
    assert preflight.headers["access-control-allow-credentials"] == "true"
    assert "authorization" in preflight.headers["access-control-allow-headers"].lower()

    assert client.get("/", headers={"Origin": origin}).headers["access-control-allow-origin"] == origin


@pytest.mark.parametrize("origin", OTHERS)
def test_every_other_origin_is_refused(client, origin):
    preflight = _preflight(client, origin)
    assert preflight.status_code == 400
    assert "access-control-allow-origin" not in preflight.headers

    assert "access-control-allow-origin" not in client.get("/", headers={"Origin": origin}).headers
