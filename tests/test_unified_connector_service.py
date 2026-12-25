"""Order status polling: which tasks a connector runs, and who polls the orders.

A trading connector runs five background tasks of its own. The status of its orders is
polled by the API: AccountsService.start() runs one loop that asks the exchange and
writes the answer, and one that writes the connector's order states every minute. The
connector's own _status_polling_task therefore stays off; with it every order would be
polled twice.
"""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from services import unified_connector_service
from services.accounts_service import AccountsService
from services.unified_connector_service import UnifiedConnectorService

# task attribute -> the connector method that has to be started for it
CONNECTOR_TASKS = {
    "_trading_rules_polling_task": "_trading_rules_polling_loop",
    "_trading_fees_polling_task": "_trading_fees_polling_loop",
    "_user_stream_tracker_task": "_create_user_stream_tracker_task",
    "_user_stream_event_listener_task": "_user_stream_event_listener",
    "_lost_orders_update_task": "_lost_orders_update_polling_loop",
}


def make_connector_service(connector):
    """The real service around one connector; only the database write is replaced."""
    service = UnifiedConnectorService.__new__(UnifiedConnectorService)
    service._trading_connectors = {"acct-1": {"nonkyc": connector}}
    service._sync_orders_to_database = AsyncMock()
    return service


def make_accounts_service(connector_service):
    """The real service with its real loops; what is not order polling is replaced."""
    service = AccountsService.__new__(AccountsService)
    service._connector_service = connector_service
    service.accounts_state = {}
    service.update_account_state_interval = 300
    service.order_status_poll_interval = 60
    service._gateway_poller_started = True  # no Gateway in these tests
    service.check_all_connectors = AsyncMock()
    service._get_connector_tokens_info = AsyncMock(return_value=[])
    service._update_gateway_balances = AsyncMock()
    service._mirror_gateway_state_to_accounts = MagicMock()
    service.dump_account_state = AsyncMock()
    service._sweep_and_prune_idempotency_claims = AsyncMock()
    service._update_account_state_task = None
    service._order_status_polling_task = None
    service.gateway_tx_poller = AsyncMock()
    service.gateway_wallet_service = AsyncMock()
    return service


async def let_tasks_run():
    for _ in range(20):
        await asyncio.sleep(0)


class TestApplicationStartUp:
    """The calls that start the polling in production are made by the application itself."""

    @pytest.mark.asyncio
    async def test_lifespan_starts_the_connector_tasks_and_the_polling_loops(self, mock_connector, monkeypatch):
        """The real main.lifespan over the real connector and accounts services. Without
        accounts_service.start() in the one, or without the await of
        _start_connector_network in the other, nobody would watch the orders."""
        import main

        # Everything that is neither the connector service nor the accounts service.
        for name in ("AsyncDatabaseManager", "MarketDataService", "TradingService", "TradingHistoryService",
                     "GatewayAMMService", "GatewayCLMMService", "GatewaySwapService", "ExecutorService",
                     "BotsOrchestrator", "BacktestingService", "DockerService", "GatewayService",
                     "SelfUpgradeService", "BotArchiver", "WebSocketManager", "ExecutorWebSocketManager"):
            stand_in = MagicMock(spec=getattr(main, name))
            monkeypatch.setattr(main, name, MagicMock(return_value=stand_in))
        for name in ("ETHKeyFileSecretManger", "GatewayConfigMap", "GatewayHttpClient"):
            monkeypatch.setattr(main, name, MagicMock())
        monkeypatch.setattr(main.BackendAPISecurity, "new_password_required", staticmethod(lambda: False))
        monkeypatch.setattr(main.BackendAPISecurity, "login_account", staticmethod(lambda **kwargs: True))
        monkeypatch.setattr(main.settings.gateway, "url", "http://localhost:15888")  # no certificates to prepare

        # One account with one connector that has one open order.
        with patch.object(unified_connector_service.AllConnectorSettings, "get_connector_settings", return_value={}):
            connectors = UnifiedConnectorService(secrets_manager=None)
        monkeypatch.setattr(unified_connector_service.fs_util, "list_folders", lambda directory: ["acct-1"])
        connectors.list_available_credentials = lambda account_name: ["nonkyc"]
        connectors._create_trading_connector = MagicMock(return_value=mock_connector)
        connectors._sync_orders_to_database = AsyncMock()
        connectors._initialize_metrics = MagicMock()  # telemetry
        accounts = make_accounts_service(connectors)
        monkeypatch.setattr(main, "UnifiedConnectorService", lambda **kwargs: connectors)
        monkeypatch.setattr(main, "AccountsService", lambda **kwargs: accounts)

        mock_connector.in_flight_orders = {"ord-1": MagicMock()}
        tasks_when_polled = []
        mock_connector._update_order_status.side_effect = lambda: tasks_when_polled.append(
            [name for name in CONNECTOR_TASKS if getattr(mock_connector, name) is not None])

        async with main.lifespan(SimpleNamespace(state=SimpleNamespace())):
            await let_tasks_run()
            loops = [accounts._update_account_state_task, accounts._order_status_polling_task]
            loops_alive = [task is not None and not task.done() for task in loops]

        # The exchange was asked twice, by the connector's initialization and by the account
        # loop, and the five tasks were there the first time: their start had been awaited.
        assert tasks_when_polled == [list(CONNECTOR_TASKS)] * 2
        assert loops_alive == [True, True]
        # Both loops wrote the connector's order states.
        assert connectors._sync_orders_to_database.await_args_list == [
            call(mock_connector, "acct-1", "nonkyc")
        ] * 2
        # Without them a retirement cannot ask the exchange for open orders, and none is ever verified.
        assert main.BotsOrchestrator.call_args.kwargs["connector_service"] is connectors

    @pytest.mark.asyncio
    async def test_lifespan_stops_before_any_service_when_the_core_lacks_a_requirement(self, monkeypatch):
        """The image was built with the wrong engine: the real check ends the start before the
        login, the database or a service exists. The start is entered as the server enters it,
        through the application, so it also fails when main.lifespan is not registered there."""
        import main
        from utils import core_compatibility

        monkeypatch.setattr(core_compatibility, "REQUIRED_CORE_SURFACE", [
            ("hummingbot.strategy_v2.models.executors_info:ExecutorInfo", "not_a_field", "a field this core lacks"),
        ])
        created = MagicMock()  # records every call of the stand-ins below
        for name in ("BackendAPISecurity", "ETHKeyFileSecretManger", "GatewayConfigMap", "GatewayHttpClient",
                     "AsyncDatabaseManager", "UnifiedConnectorService", "MarketDataService", "TradingService",
                     "AccountsService", "TradingHistoryService", "GatewayAMMService", "GatewayCLMMService",
                     "GatewaySwapService", "ExecutorService", "BotsOrchestrator", "BacktestingService",
                     "DockerService", "GatewayService", "SelfUpgradeService", "BotArchiver", "WebSocketManager",
                     "ExecutorWebSocketManager"):
            monkeypatch.setattr(main, name, getattr(created, name))
        monkeypatch.setattr(main.settings.gateway, "url", "http://localhost:15888")  # no certificates to prepare

        with pytest.raises(RuntimeError, match="ExecutorInfo.not_a_field"):
            async with main.app.router.lifespan_context(main.app):
                pytest.fail("the application started on a core that lacks a requirement")

        assert created.mock_calls == []


class TestStartConnectorNetwork:
    """A connector's five tasks are started, and its orders are polled by the API."""

    @pytest.mark.asyncio
    async def test_orders_are_polled_on_a_core_without_the_gateway_connector(self, mock_connector, monkeypatch):
        """Gateway is retired, and the import of its connector may fail. Asking whether a
        connector is one must not end the round before NonKYC is polled."""
        monkeypatch.setattr(unified_connector_service, "Gateway", None)
        await self.test_status_polling_task_is_started(mock_connector)

    @pytest.mark.asyncio
    async def test_status_polling_task_is_started(self, mock_connector):
        """AccountsService.start() starts the loops that poll the order status."""
        mock_connector.in_flight_orders = {"ord-1": MagicMock()}
        connectors = make_connector_service(mock_connector)
        accounts = make_accounts_service(connectors)

        accounts.start()
        tasks = [accounts._update_account_state_task, accounts._order_status_polling_task]
        try:
            await let_tasks_run()

            assert not any(task.done() for task in tasks), "a polling loop ended"
            # The exchange was asked for the open orders ...
            mock_connector._update_order_status.assert_awaited_once()
            # ... and both loops wrote the connector's order states.
            assert connectors._sync_orders_to_database.await_args_list == [
                call(mock_connector, "acct-1", "nonkyc")
            ] * 2
        finally:
            for task in tasks:
                task.cancel()

    @pytest.mark.asyncio
    async def test_all_six_tasks_started(self, mock_connector):
        """Five tasks on the connector; the sixth, status polling, is the API's (above)."""
        service = make_connector_service(mock_connector)

        await service._start_connector_network(mock_connector)
        try:
            await let_tasks_run()

            for task_name, starter in CONNECTOR_TASKS.items():
                assert getattr(mock_connector, task_name) is not None, f"{task_name} was not started"
                getattr(mock_connector, starter).assert_called_once_with()

            # Neither directly nor through start_network(), which starts it as well.
            assert mock_connector._status_polling_task is None
            mock_connector._status_polling_loop.assert_not_called()
            mock_connector.start_network.assert_not_called()
        finally:
            for task_name in CONNECTOR_TASKS:
                getattr(mock_connector, task_name).cancel()

    @pytest.mark.asyncio
    async def test_start_stops_a_leftover_status_task(self, mock_connector):
        """A status task that something else started does not survive the start."""
        service = make_connector_service(mock_connector)
        leftover = MagicMock()
        mock_connector._status_polling_task = leftover

        await service._start_connector_network(mock_connector)
        try:
            leftover.cancel.assert_called_once()
            assert mock_connector._status_polling_task is None
        finally:
            for task_name in CONNECTOR_TASKS:
                getattr(mock_connector, task_name).cancel()

    @pytest.mark.asyncio
    async def test_stop_cleans_up_status_polling(self, mock_connector):
        """_stop_connector_network must cancel _status_polling_task."""
        service = make_connector_service(mock_connector)

        # Give the connector a running task
        mock_task = MagicMock()
        mock_connector._status_polling_task = mock_task

        await service._stop_connector_network(mock_connector)

        mock_task.cancel.assert_called_once()
        assert mock_connector._status_polling_task is None
        mock_connector.stop_network.assert_awaited_once()
