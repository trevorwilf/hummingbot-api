"""Order status polling: which tasks a connector runs, and who polls the orders.

A trading connector runs five background tasks of its own. The status of its orders is
polled by the API: AccountsService.start() runs one loop that asks the exchange and
writes the answer, and one that writes the connector's order states every minute. The
connector's own _status_polling_task therefore stays off; with it every order would be
polled twice.
"""
import asyncio
from unittest.mock import AsyncMock, MagicMock, call

import pytest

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
    return service


async def let_tasks_run():
    for _ in range(20):
        await asyncio.sleep(0)


class TestStartConnectorNetwork:
    """A connector's five tasks are started, and its orders are polled by the API."""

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
