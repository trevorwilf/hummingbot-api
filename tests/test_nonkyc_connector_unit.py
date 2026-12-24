"""Unit tests for NonKYC connector components (no live API calls).

The connector is part of the owner's engine. An engine without it is a failure here,
not a reason to skip.
"""
import hashlib
import hmac
from unittest.mock import MagicMock

from hummingbot.connector.exchange.nonkyc.nonkyc_auth import NonkycAuth
from hummingbot.connector.exchange.nonkyc.nonkyc_constants import API_VERSION, ORDER_STATE, REST_URL, WS_URL
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, RESTRequest


def make_auth():
    """An auth object with throwaway values and a clock that stands still."""
    time_provider = MagicMock()
    time_provider.time.return_value = 1_700_000_000.0
    return NonkycAuth(api_key="test_key", secret_key="test_secret", time_provider=time_provider), time_provider


def exchange_signature(url, nonce, body=""):
    """The exchange's rule: HMAC-SHA256(secret, key + url + [body] + nonce)."""
    message = "test_key" + url + body + nonce
    return hmac.new(b"test_secret", message.encode("utf-8"), hashlib.sha256).hexdigest()


class TestNonKYCAuth:
    """Test HMAC-SHA256 authentication, through the call the engine signs every request with."""

    async def test_generate_auth_dict_get(self):
        """GET request auth should include API key, nonce, and signature."""
        auth, time_provider = make_auth()
        url = "https://api.nonkyc.io/api/v2/balances"
        request = await auth.rest_authenticate(RESTRequest(method=RESTMethod.GET, url=url, is_auth_required=True))
        headers = request.headers

        assert headers["X-API-KEY"] == "test_key"
        # Nonce should be numeric, and come from the clock the connector synchronizes
        assert headers["X-API-NONCE"].isdigit()
        time_provider.time.assert_called()
        assert headers["X-API-SIGN"] == exchange_signature(url, headers["X-API-NONCE"])

    async def test_generate_auth_dict_post(self):
        """POST request auth should include request body in signature."""
        auth, _ = make_auth()
        url = "https://api.nonkyc.io/api/v2/createorder"
        body = '{"symbol":"BTC-USDT","side":"buy","type":"limit","quantity":"0.001","price":"50000"}'
        request = await auth.rest_authenticate(
            RESTRequest(method=RESTMethod.POST, url=url, data=body, is_auth_required=True)
        )
        headers = request.headers

        assert headers["X-API-SIGN"] == exchange_signature(url, headers["X-API-NONCE"], body)


class TestNonKYCConstants:
    """Verify connector constants are correctly defined."""

    def test_rest_url_format(self):
        """REST URL should be https with correct base path."""
        assert REST_URL.startswith("https://"), "REST URL must use HTTPS"
        assert "nonkyc.io" in REST_URL
        assert API_VERSION == "v2"

    def test_ws_url_format(self):
        """WebSocket URL should use wss://."""
        assert WS_URL.startswith("wss://"), "WebSocket URL must use WSS"

    def test_order_state_mapping_completeness(self):
        """ORDER_STATE mapping should cover all expected states."""
        required_states = ["new", "New", "Filled", "Cancelled", "Expired"]
        for state in required_states:
            assert state in ORDER_STATE or state.lower() in ORDER_STATE, (
                f"Missing state mapping for '{state}'"
            )
