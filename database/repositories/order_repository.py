import logging
from datetime import datetime
from decimal import Decimal
from typing import Dict, List, Optional, Tuple

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from database.models import Order
from database.order_status import ACTIVE_ORDER_STATUSES

logger = logging.getLogger(__name__)


def stored_quantity(value) -> Decimal:
    """The number that a stored quantity stands for.

    Quantities are written as Decimals. Older builds wrote them as floats, and SQLite has no
    other way: 0.1 then comes back as 0.100000000000000006, more than a fill of 0.1. A value
    that is exactly what a float leaves in the column is read as the number the float stood
    for. Every other value is returned as it is, so no difference is rounded away.
    """
    quantity = Decimal(str(value or 0))
    as_float = float(quantity)
    if format(as_float, ".18f") == format(quantity, ".18f"):
        return Decimal(str(as_float))
    return quantity


class OrderRepository:
    # Client order ids are batched into `IN (...)` clauses of at most this size so a
    # connector with a very large book does not build an unbounded bind-parameter list.
    CLIENT_ID_CHUNK_SIZE = 500

    # Default cap for `get_active_orders`. Callers that need the complete book
    # (connector startup, for instance) must pass `limit=None`.
    DEFAULT_ACTIVE_ORDERS_LIMIT = 1000

    def __init__(self, session: AsyncSession):
        self.session = session

    async def create_order(self, order_data: Dict) -> Order:
        """Create a new order record."""
        order = Order(**order_data)
        self.session.add(order)
        await self.session.flush()  # Get the ID
        return order

    async def get_order_by_client_id(self, client_order_id: str, for_update: bool = False) -> Optional[Order]:
        """Get an order by its client order ID.

        ``for_update`` locks the row until the end of the transaction and reads it as it is
        under the lock. Without populate_existing an order that the session has loaded before
        would keep its old values, although another process changed the row in between.
        """
        query = select(Order).where(Order.client_order_id == client_order_id)
        if for_update:
            query = query.with_for_update().execution_options(populate_existing=True)
        result = await self.session.execute(query)
        return result.scalar_one_or_none()

    async def get_orders_by_client_ids(self, client_order_ids: List[str]) -> List[Order]:
        """Get the orders matching a batch of client order IDs.

        Batched sibling of `get_order_by_client_id`: one query per `CLIENT_ID_CHUNK_SIZE`
        ids instead of one round trip per id. Ids with no row are simply absent from the
        result; no status filter is applied, so rows already in a terminal state come back
        too and can still be corrected.
        """
        if not client_order_ids:
            return []

        orders: List[Order] = []
        ids = list(client_order_ids)
        for start in range(0, len(ids), self.CLIENT_ID_CHUNK_SIZE):
            chunk = ids[start:start + self.CLIENT_ID_CHUNK_SIZE]
            result = await self.session.execute(
                select(Order).where(Order.client_order_id.in_(chunk))
            )
            orders.extend(result.scalars().all())
        return orders

    async def update_order_status(self, client_order_id: str, status: str,
                                  error_message: Optional[str] = None) -> Optional[Order]:
        """Update order status and optional error message."""
        order = await self.get_order_by_client_id(client_order_id)
        if order:
            order.status = status
            if error_message:
                order.error_message = error_message
            await self.session.flush()
        return order

    async def update_order_fill(self, client_order_id: str, filled_amount: Decimal,
                              fill_price: Decimal, fee_paid: Decimal = None,
                              fee_currency: str = None, exchange_order_id: str = None) -> Optional[Order]:
        """Apply ONE fill to the order's aggregates (CDX-006).

        ``fill_price`` is this fill's execution price; ``average_fill_price``
        becomes the incremental VWAP over all fills applied so far. Callers
        must apply each fill exactly once — dedup is the trade insert's job
        (TradeRepository.insert_trade_if_new), in the same transaction.

        ``fee_paid=None`` means that the fee of this fill is not known; a fill
        without a fee passes 0.

        The row is read with FOR UPDATE: two DISTINCT concurrent fills would
        otherwise both read the same pre-fill aggregates and the last writer
        would erase the other fill (lost update on money). Postgres renders
        the lock; sqlite renders nothing — there the in-process per-order
        lock in OrdersRecorder plus sqlite's single-writer model cover it.
        """
        order = await self.get_order_by_client_id(client_order_id, for_update=True)
        if order:
            prev_filled = stored_quantity(order.filled_amount)
            prev_avg = (
                Decimal(str(order.average_fill_price))
                if order.average_fill_price is not None else Decimal(0)
            )
            # Stays a Decimal: a float would drop a small fill of a large order.
            new_filled = prev_filled + filled_amount
            order.filled_amount = new_filled

            # Incremental VWAP in Decimal: weight the previous average by the
            # previously filled amount and this fill by its own amount.
            if new_filled > 0:
                new_avg = (prev_avg * prev_filled + fill_price * filled_amount) / new_filled
                order.average_fill_price = new_avg

            # Add to existing fees. Once the fee of one fill is unknown the total is
            # unknown too, and stays NULL: the sum of the other fills would pass for
            # the whole fee. The known fees remain on the trades.
            if fee_paid is None:
                order.fee_paid = None
            elif order.fee_paid is not None or prev_filled == 0:
                previous_fee = Decimal(str(order.fee_paid or 0))
                order.fee_paid = previous_fee + fee_paid
            if fee_currency:
                order.fee_currency = fee_currency
            if exchange_order_id:
                order.exchange_order_id = exchange_order_id

            # Status derives from post-fill aggregates
            if new_filled >= stored_quantity(order.amount):
                order.status = "FILLED"
            elif new_filled > 0:
                order.status = "PARTIALLY_FILLED"

            await self.session.flush()
        return order

    @staticmethod
    def _filter_orders(query, account_names: Optional[List[str]] = None,
                       connector_names: Optional[List[str]] = None,
                       trading_pairs: Optional[List[str]] = None,
                       status: Optional[str] = None,
                       start_time: Optional[int] = None,
                       end_time: Optional[int] = None):
        """Apply the order-history filters shared by `get_orders` and `count_orders`.

        `account_names=None` means every account; an empty list matches none.
        """
        if account_names is not None:
            query = query.where(Order.account_name.in_(account_names))
        if connector_names:
            query = query.where(Order.connector_name.in_(connector_names))
        if trading_pairs:
            query = query.where(Order.trading_pair.in_(trading_pairs))
        if status:
            query = query.where(Order.status == status)
        if start_time:
            start_dt = datetime.fromtimestamp(start_time / 1000)
            query = query.where(Order.created_at >= start_dt)
        if end_time:
            end_dt = datetime.fromtimestamp(end_time / 1000)
            query = query.where(Order.created_at <= end_dt)
        return query

    async def get_orders(self, account_names: Optional[List[str]] = None,
                         connector_names: Optional[List[str]] = None,
                         trading_pairs: Optional[List[str]] = None,
                         status: Optional[str] = None,
                         start_time: Optional[int] = None,
                         end_time: Optional[int] = None,
                         limit: int = 100,
                         before: Optional[Tuple[datetime, str]] = None) -> List[Order]:
        """Get orders newest first, keyset-paginated on (created_at, client_order_id).

        `before` is the (created_at, client_order_id) of the last order already served;
        only orders strictly older than it come back. created_at alone is not unique --
        orders placed in the same microsecond share it -- so client_order_id breaks the
        tie in both the ordering and the cut, and no order is skipped or served twice.
        """
        query = self._filter_orders(
            select(Order), account_names, connector_names, trading_pairs, status, start_time, end_time
        )
        if before is not None:
            # A row-value comparison, not the equivalent OR: PostgreSQL derives
            # `created_at <= cursor` from it as a range bound on ix_orders_created_at, so a
            # deep page starts at the cursor. The OR runs as a filter that walks every
            # newer order first, making each page cost linear in how deep it is.
            query = query.where(tuple_(Order.created_at, Order.client_order_id) < tuple_(*before))

        query = query.order_by(Order.created_at.desc(), Order.client_order_id.desc()).limit(limit)

        result = await self.session.execute(query)
        return result.scalars().all()

    async def count_orders(self, account_names: Optional[List[str]] = None,
                           connector_names: Optional[List[str]] = None,
                           trading_pairs: Optional[List[str]] = None,
                           status: Optional[str] = None,
                           start_time: Optional[int] = None,
                           end_time: Optional[int] = None) -> int:
        """Count the orders `get_orders` would page through with the same filters."""
        query = self._filter_orders(
            select(func.count()).select_from(Order),
            account_names, connector_names, trading_pairs, status, start_time, end_time,
        )
        result = await self.session.execute(query)
        return result.scalar_one()

    async def get_active_orders(self, account_name: Optional[str] = None,
                                connector_name: Optional[str] = None,
                                trading_pair: Optional[str] = None,
                                limit: Optional[int] = DEFAULT_ACTIVE_ORDERS_LIMIT) -> List[Order]:
        """Get active orders (``database.order_status.ACTIVE_ORDER_STATUSES``).

        `limit` caps how many rows come back, newest first; pass `limit=None` to get the
        whole book with no cap. A query that reaches the cap logs a warning, so a
        truncated result is never silent.
        """
        query = select(Order).where(
            Order.status.in_(ACTIVE_ORDER_STATUSES)
        )

        # Apply filters
        if account_name:
            query = query.where(Order.account_name == account_name)
        if connector_name:
            query = query.where(Order.connector_name == connector_name)
        if trading_pair:
            query = query.where(Order.trading_pair == trading_pair)

        query = query.order_by(Order.created_at.desc())
        if limit is not None:
            query = query.limit(limit)

        result = await self.session.execute(query)
        orders = result.scalars().all()

        if limit is not None and len(orders) >= limit:
            logger.warning(
                f"get_active_orders returned {len(orders)} orders, reaching its limit of {limit}; "
                f"older active orders may have been truncated "
                f"(account={account_name}, connector={connector_name}, trading_pair={trading_pair})"
            )

        return orders

    async def get_orders_summary(self, account_name: Optional[str] = None,
                                 start_time: Optional[int] = None,
                                 end_time: Optional[int] = None) -> Dict:
        """Get order summary statistics using a single DB-level aggregate query."""
        query = select(Order.status, func.count()).group_by(Order.status)

        # Apply the same filters as get_orders
        if account_name:
            query = query.where(Order.account_name == account_name)
        if start_time:
            start_dt = datetime.fromtimestamp(start_time / 1000)
            query = query.where(Order.created_at >= start_dt)
        if end_time:
            end_dt = datetime.fromtimestamp(end_time / 1000)
            query = query.where(Order.created_at <= end_dt)

        result = await self.session.execute(query)
        counts = {status: count for status, count in result.all()}

        total_orders = sum(counts.values())
        filled_orders = counts.get("FILLED", 0)
        cancelled_orders = counts.get("CANCELLED", 0)
        failed_orders = counts.get("FAILED", 0)
        active_orders = sum(counts.get(status, 0) for status in ACTIVE_ORDER_STATUSES)

        return {
            "total_orders": total_orders,
            "filled_orders": filled_orders,
            "cancelled_orders": cancelled_orders,
            "failed_orders": failed_orders,
            "active_orders": active_orders,
            "fill_rate": filled_orders / total_orders if total_orders > 0 else 0,
        }

    def to_dict(self, order: Order) -> Dict:
        """Convert Order model to dictionary format."""
        return {
            "order_id": order.client_order_id,
            "account_name": order.account_name,
            "connector_name": order.connector_name,
            "trading_pair": order.trading_pair,
            "trade_type": order.trade_type,
            "order_type": order.order_type,
            "amount": float(order.amount),
            "price": float(order.price) if order.price else None,
            "status": order.status,
            "filled_amount": float(order.filled_amount),
            "average_fill_price": float(order.average_fill_price) if order.average_fill_price else None,
            "fee_paid": float(order.fee_paid) if order.fee_paid else None,
            "fee_currency": order.fee_currency,
            "created_at": order.created_at.isoformat(),
            "updated_at": order.updated_at.isoformat(),
            "exchange_order_id": order.exchange_order_id,
            "error_message": order.error_message,
        }
