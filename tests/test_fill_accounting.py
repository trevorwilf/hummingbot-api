"""Phase 8 (CDX-006): fills accounting — insert-first dedup + incremental VWAP.

Covers:
  * Duplicate delivery of the same scoped fill (account, connector,
    exchange_trade_id) inserts exactly one trade row and counts order
    aggregates exactly once (mutation: drop the conflict guard / revert to
    aggregate-mutation-before-dedup and these fail with doubled aggregates).
  * average_fill_price is the incremental VWAP over all fills —
    1@100 then 1@200 -> 150 (spec formula; the OLD latest-price code yields
    200, so this fails on revert by construction), uneven weights
    1@100 then 3@200 -> 175.
  * The dedup constraint is SCOPED: the same exchange_trade_id under a
    different account records a second trade (and its aggregates); the same
    scoped triple with a DIFFERENT synthetic trade_id is still deduped.
  * Fills WITHOUT an exchange-assigned id map to NULL exchange_trade_id and
    never falsely collide; exact re-delivery of an id-less fill still dedups
    via the trade_id fallback.
  * Transactionality: a forced failure between the trade insert and the
    aggregate update rolls back BOTH (no trade-without-aggregate, no
    aggregate-without-trade), and a later re-delivery of that fill succeeds.
  * The schema migration (phase 9 / CDX-013 replaced this phase's ad-hoc
    startup ALTERs with alembic revision 0002) upgrades the DEPLOYED trades
    table: columns added, scoped unique index enforced. Startup no longer
    installs the index, so CDX-R03's guarantee is now that the real startup
    entrypoint (AsyncDatabaseManager.verify_schema_at_head) REFUSES to serve
    against a database that has not been migrated.
  * The scoped constraint's CONNECTOR axis: the same (account,
    exchange_trade_id) under two different connectors is two legitimate
    fills — both recorded, on the app path and on the migrated-legacy-table
    path (CDX-R02).
  * Concurrency (CDX-R01): two DISTINCT fills for one order handled as
    concurrent tasks are serialized by the per-order lock — the second
    cannot enter the critical section while the first is mid-transaction,
    and both fills land in the aggregates (no lost update).
  * API-1.3: an unknown fee is recorded as missing and not as zero; a
    completion does not fill an order whose recorded fills are smaller than
    its amount; a fill that overtakes the creation of its order is recorded;
    two accounts with the same exchange order id stay apart; and the active
    order states, with the order that waits for its cancellation, are the same
    for the queries, the retirement, the connector and the live endpoint.
  * Quantities stay exact: no fill is too small for the total, and no missing
    fill is too small to be noticed.

Test authenticity: everything runs the REAL OrdersRecorder fill handler and
REAL repositories against a REAL sqlite database with real OrderFilledEvent
objects from the hummingbot package. The environment has no async sqlite
driver, so a thin adapter awaits the same calls against a synchronous Session
(the pattern established in test_retirement_fsm.py) — every SQL statement,
constraint and rollback executes for real. The only patched thing is the
fault injection for the transactionality test. Expected values are derived
from the phase spec (the VWAP formula), never from running the implementation.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import create_engine, event as sqlalchemy_event, inspect, select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from hummingbot.connector.client_order_tracker import ClientOrderTracker
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate
from hummingbot.core.data_type.trade_fee import AddedToCostTradeFee, TokenAmount
from hummingbot.core.event.events import BuyOrderCompletedEvent, BuyOrderCreatedEvent, OrderFilledEvent
from hummingbot.core.pubsub import PubSub

from database.connection import AsyncDatabaseManager
from database.models import Base, Order, Trade
from database.order_status import ACTIVE_ORDER_STATUSES
from database.repositories.order_repository import OrderRepository
from database.repositories.trade_repository import TradeRepository
from models import ActiveOrderFilterRequest
from routers import trading
from services import unified_connector_service
from services.bots_orchestrator import BotsOrchestrator, RetirementTimeouts
from services.orders_recorder import OrdersRecorder
from services.unified_connector_service import UnifiedConnectorService
from test_retirement_fsm import StubExchange, make_instance, open_order


# ---------------------------------------------------------------------------
# Real-DB plumbing (sync sqlite driver adapted to the async session surface)
# ---------------------------------------------------------------------------

class SyncSessionAdapter:
    """Awaitable facade over a synchronous Session — real SQL, real sqlite."""

    def __init__(self, session):
        self._session = session

    def add(self, obj):
        self._session.add(obj)

    def get_bind(self, *args, **kwargs):
        return self._session.get_bind()

    async def execute(self, *args, **kwargs):
        return self._session.execute(*args, **kwargs)

    async def flush(self):
        self._session.flush()

    async def refresh(self, obj):
        self._session.refresh(obj)


class RealSqliteDBManager:
    """get_session_context() against one shared in-memory sqlite DB, or against a file that
    every session opens with a connection of its own, as two processes do."""

    def __init__(self, path=None):
        if path is None:
            self.engine = create_engine(
                "sqlite://",
                poolclass=StaticPool,
                connect_args={"check_same_thread": False},
            )
        else:
            self.engine = create_engine(f"sqlite:///{path.as_posix()}")
        Base.metadata.create_all(self.engine)
        self._sessionmaker = sessionmaker(self.engine, expire_on_commit=False)

    @asynccontextmanager
    async def get_session_context(self):
        session = self._sessionmaker()
        try:
            yield SyncSessionAdapter(session)
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()


@pytest.fixture
def db():
    return RealSqliteDBManager()


ACCOUNT = "acct-1"
CONNECTOR = "nonkyc"
PAIR = "XMR-USDT"
TS = 1_700_000_000.0


def make_recorder(db, account=ACCOUNT, connector=CONNECTOR):
    return OrdersRecorder(db_manager=db, account_name=account, connector_name=connector)


def fill_event(order_id, price, amount, exchange_trade_id="", ts=TS, fee=None, **fields):
    """A REAL hummingbot OrderFilledEvent, as the connector would emit it. Without
    ``fee`` the fill has no fee, which is a known fee of zero. ``fields`` are further
    fields of the event."""
    return OrderFilledEvent(
        timestamp=ts,
        order_id=order_id,
        trading_pair=PAIR,
        trade_type=TradeType.BUY,
        order_type=OrderType.LIMIT,
        price=Decimal(str(price)),
        amount=Decimal(str(amount)),
        trade_fee=AddedToCostTradeFee() if fee is None else fee,
        exchange_trade_id=exchange_trade_id,
        **fields,
    )


def created_event(order_id, amount, exchange_order_id):
    """A REAL hummingbot BuyOrderCreatedEvent."""
    return BuyOrderCreatedEvent(
        timestamp=TS,
        type=OrderType.LIMIT,
        trading_pair=PAIR,
        amount=Decimal(str(amount)),
        price=Decimal("100"),
        order_id=order_id,
        creation_timestamp=TS,
        exchange_order_id=exchange_order_id,
    )


def completed_event(order_id, amount, exchange_order_id="EX-1"):
    """A REAL hummingbot BuyOrderCompletedEvent."""
    return BuyOrderCompletedEvent(
        timestamp=TS,
        order_id=order_id,
        base_asset="XMR",
        quote_asset="USDT",
        base_asset_amount=Decimal(str(amount)),
        quote_asset_amount=Decimal(str(amount)) * 100,
        order_type=OrderType.LIMIT,
        exchange_order_id=exchange_order_id,
    )


def tracked_order(order_id, amount, state=OrderState.PENDING_CREATE, exchange_order_id=None):
    """A REAL hummingbot InFlightOrder, as the connector tracks it."""
    return InFlightOrder(
        client_order_id=order_id,
        trading_pair=PAIR,
        order_type=OrderType.LIMIT,
        trade_type=TradeType.BUY,
        amount=Decimal(str(amount)),
        creation_timestamp=TS,
        price=Decimal("100"),
        exchange_order_id=exchange_order_id,
        initial_state=state,
    )


async def finish_tasks(recorder):
    """Let the handlers of the events that were delivered so far run to their end."""
    while recorder._pending_tasks:
        await asyncio.gather(*recorder._pending_tasks)
        # A finished task leaves the set only in the next turn of the loop, and the
        # gather of tasks that are all finished does not wait for one.
        await asyncio.sleep(0)


def recorder_warnings(caplog):
    return [r.getMessage() for r in caplog.records
            if r.name == "services.orders_recorder" and r.levelno == logging.WARNING]


async def seed_order(db, client_order_id="ord-1", account=ACCOUNT, amount=2, connector=CONNECTOR, status="OPEN"):
    async with db.get_session_context() as session:
        session.add(Order(
            client_order_id=client_order_id,
            account_name=account,
            connector_name=connector,
            trading_pair=PAIR,
            trade_type="BUY",
            order_type="LIMIT",
            amount=amount,
            status=status,
            filled_amount=0,
        ))
        await session.flush()


async def fetch_order(db, client_order_id="ord-1"):
    async with db.get_session_context() as session:
        res = await session.execute(
            select(Order).where(Order.client_order_id == client_order_id)
        )
        return res.scalar_one()


async def fetch_trades(db):
    async with db.get_session_context() as session:
        res = await session.execute(select(Trade).order_by(Trade.id))
        return list(res.scalars().all())


# ===========================================================================
# Duplicate delivery — aggregates counted exactly once
# ===========================================================================

class TestDuplicateDelivery:

    @pytest.mark.asyncio
    async def test_same_scoped_fill_replayed_counts_once(self, db):
        """Spec (a): replaying the same scoped exchange_trade_id leaves exactly
        one trade row and single-counted aggregates. Fails if the conflict
        guard is dropped or aggregates are mutated before the dedup."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)
        event = fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1")

        await recorder._handle_order_filled(event)
        await recorder._handle_order_filled(event)

        trades = await fetch_trades(db)
        assert len(trades) == 1
        order = await fetch_order(db)
        assert float(order.filled_amount) == 1.0  # not 2.0
        assert float(order.average_fill_price) == 100.0
        assert order.status == "PARTIALLY_FILLED"  # never flipped to FILLED

    @pytest.mark.asyncio
    async def test_scoped_dedup_fires_even_with_distinct_trade_id(self, db):
        """The (account, connector, exchange_trade_id) constraint itself — a
        second insert with a DIFFERENT synthetic trade_id but the same scoped
        triple must insert nothing and return None."""
        await seed_order(db)
        order = await fetch_order(db)
        base = {
            "order_id": order.id,
            "account_name": ACCOUNT,
            "connector_name": CONNECTOR,
            "exchange_trade_id": "T9",
            "timestamp": datetime.fromtimestamp(TS),
            "trading_pair": PAIR,
            "trade_type": "BUY",
            "amount": 1.0,
            "price": 100.0,
            "fee_paid": 0,
            "fee_currency": None,
        }
        async with db.get_session_context() as session:
            repo = TradeRepository(session)
            first = await repo.insert_trade_if_new({**base, "trade_id": "A"})
            second = await repo.insert_trade_if_new({**base, "trade_id": "B"})
        assert first is not None
        assert second is None
        assert len(await fetch_trades(db)) == 1

    @pytest.mark.asyncio
    async def test_exact_duplicate_idless_fill_deduped(self, db):
        """A fill the exchange gave no id for, delivered twice byte-identically,
        still dedups (trade_id fallback: order_id + timestamp + amount + price)."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)
        event = fill_event("ord-1", price=100, amount=1, exchange_trade_id="")

        await recorder._handle_order_filled(event)
        await recorder._handle_order_filled(event)

        assert len(await fetch_trades(db)) == 1
        order = await fetch_order(db)
        assert float(order.filled_amount) == 1.0

    @pytest.mark.asyncio
    async def test_idless_fill_that_an_older_build_recorded_is_deduped(self, db):
        """Older builds left the price out of the fallback id. A replay of such a fill is a
        duplicate; another price at the same time is another fill, also next to an old row."""
        price = 0.0000123456789012345  # more digits than the column has
        await seed_order(db, amount=3)
        async with db.get_session_context() as session:
            order = await OrderRepository(session).get_order_by_client_id("ord-1")
            await TradeRepository(session).insert_trade_if_new({
                "order_id": order.id, "trade_id": f"ord-1_{TS}_1.0", "account_name": ACCOUNT,
                "connector_name": CONNECTOR, "exchange_trade_id": None,
                "timestamp": datetime.fromtimestamp(TS), "trading_pair": PAIR, "trade_type": "BUY",
                "amount": 1.0, "price": price, "fee_paid": 0, "fee_currency": None,
            })
            order.filled_amount = 1.0
        recorder = make_recorder(db)

        await recorder._handle_order_filled(fill_event("ord-1", price=price, amount=1))
        assert len(await fetch_trades(db)) == 1
        assert float((await fetch_order(db)).filled_amount) == 1.0

        await recorder._handle_order_filled(fill_event("ord-1", price=200, amount=1))
        assert len(await fetch_trades(db)) == 2
        assert float((await fetch_order(db)).filled_amount) == 2.0


# ===========================================================================
# VWAP — spec formula, never latest-price
# ===========================================================================

class TestVWAP:

    @pytest.mark.asyncio
    async def test_vwap_two_equal_fills(self, db):
        """Spec (b): 1@100 then 1@200 -> average_fill_price == 150.
        The OLD latest-price code yields 200 — this fails on revert."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)

        await recorder._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await recorder._handle_order_filled(
            fill_event("ord-1", price=200, amount=1, exchange_trade_id="T2"))

        order = await fetch_order(db)
        assert float(order.average_fill_price) == 150.0
        assert float(order.filled_amount) == 2.0
        assert order.status == "FILLED"
        assert len(await fetch_trades(db)) == 2

    @pytest.mark.asyncio
    async def test_vwap_uneven_weights(self, db):
        """Spec formula with uneven weights: (100*1 + 200*3) / 4 == 175."""
        await seed_order(db, amount=4)
        async with db.get_session_context() as session:
            repo = OrderRepository(session)
            await repo.update_order_fill("ord-1", Decimal("1"), Decimal("100"))
            await repo.update_order_fill("ord-1", Decimal("3"), Decimal("200"))
        order = await fetch_order(db)
        assert float(order.average_fill_price) == 175.0
        assert order.status == "FILLED"

    @pytest.mark.asyncio
    async def test_first_fill_vwap_is_fill_price(self, db):
        """prev_filled == 0: the formula degenerates to the fill price."""
        await seed_order(db, amount=2)
        async with db.get_session_context() as session:
            await OrderRepository(session).update_order_fill(
                "ord-1", Decimal("1"), Decimal("123.5"))
        order = await fetch_order(db)
        assert float(order.average_fill_price) == 123.5
        assert order.status == "PARTIALLY_FILLED"


# ===========================================================================
# Scoping — same exchange id under another account is a different fill
# ===========================================================================

class TestScoping:

    @pytest.mark.asyncio
    async def test_same_exchange_trade_id_different_account_both_recorded(self, db):
        """Spec (c): the constraint is (account, connector, exchange_trade_id),
        not the bare exchange id — both accounts' fills are recorded and both
        orders' aggregates updated."""
        await seed_order(db, client_order_id="ord-1", account="acct-1", amount=1)
        await seed_order(db, client_order_id="ord-2", account="acct-2", amount=1)
        rec1 = make_recorder(db, account="acct-1")
        rec2 = make_recorder(db, account="acct-2")

        await rec1._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await rec2._handle_order_filled(
            fill_event("ord-2", price=100, amount=1, exchange_trade_id="T1"))

        trades = await fetch_trades(db)
        assert len(trades) == 2
        assert {t.account_name for t in trades} == {"acct-1", "acct-2"}
        for cid in ("ord-1", "ord-2"):
            order = await fetch_order(db, cid)
            assert float(order.filled_amount) == 1.0
            assert order.status == "FILLED"

    @pytest.mark.asyncio
    async def test_same_exchange_trade_id_different_connector_both_recorded(self, db):
        """CDX-R02: the connector axis of the scope. The same account seeing
        the same exchange_trade_id on two DIFFERENT connectors is two
        legitimate fills — a constraint reduced to (account,
        exchange_trade_id) would wrongly discard the second one."""
        await seed_order(db, client_order_id="ord-1", amount=1, connector="nonkyc")
        await seed_order(db, client_order_id="ord-2", amount=1, connector="other-dex")
        rec1 = make_recorder(db, connector="nonkyc")
        rec2 = make_recorder(db, connector="other-dex")

        await rec1._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await rec2._handle_order_filled(
            fill_event("ord-2", price=100, amount=1, exchange_trade_id="T1"))

        trades = await fetch_trades(db)
        assert len(trades) == 2
        assert {t.connector_name for t in trades} == {"nonkyc", "other-dex"}
        for cid in ("ord-1", "ord-2"):
            order = await fetch_order(db, cid)
            assert float(order.filled_amount) == 1.0
            assert order.status == "FILLED"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("seconds_apart", [60, 0], ids=["later", "same_time_other_price"])
    async def test_idless_fills_never_falsely_collide(self, db, seconds_apart):
        """Two DISTINCT fills without an exchange id (NULL scoped column) must
        both count — a non-null empty-string column would wrongly dedup the
        second one."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)

        await recorder._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="", ts=TS))
        await recorder._handle_order_filled(
            fill_event("ord-1", price=200, amount=1, exchange_trade_id="", ts=TS + seconds_apart))

        assert len(await fetch_trades(db)) == 2
        order = await fetch_order(db)
        assert float(order.filled_amount) == 2.0
        assert float(order.average_fill_price) == 150.0


# ===========================================================================
# Transactionality — trade insert and aggregate update live or die together
# ===========================================================================

class TestTransactionality:

    @pytest.mark.asyncio
    async def test_failure_between_insert_and_aggregate_leaves_no_partial_state(self, db):
        """Spec (d): fault injected between the trade insert and the aggregate
        update — the shared transaction rolls back BOTH, and the fill is still
        recordable on re-delivery (no phantom dedup row survives)."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)
        event = fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1")

        with patch.object(OrderRepository, "update_order_fill",
                          new=AsyncMock(side_effect=RuntimeError("injected crash"))):
            await recorder._handle_order_filled(event)

        assert len(await fetch_trades(db)) == 0  # insert rolled back with the failure
        order = await fetch_order(db)
        assert float(order.filled_amount) == 0.0
        assert order.average_fill_price is None
        assert order.status == "OPEN"

        # Re-delivery after the fault heals: recorded exactly once.
        await recorder._handle_order_filled(event)
        assert len(await fetch_trades(db)) == 1
        order = await fetch_order(db)
        assert float(order.filled_amount) == 1.0
        assert float(order.average_fill_price) == 100.0

    @pytest.mark.asyncio
    async def test_unknown_order_records_nothing(self, db):
        """A fill for an order we never saw mutates nothing (fail-closed)."""
        recorder = make_recorder(db)
        await recorder._handle_order_filled(
            fill_event("ghost-order", price=100, amount=1, exchange_trade_id="T1"))
        assert len(await fetch_trades(db)) == 0


# ===========================================================================
# Concurrency — distinct fills for one order must serialize (CDX-R01)
# ===========================================================================

class TestConcurrentDistinctFills:

    @pytest.mark.asyncio
    async def test_concurrent_distinct_fills_serialize_and_both_count(self, db):
        """Two DIFFERENT fills for one order arrive as concurrent tasks (the
        recorder spawns one task per event). Without per-order serialization
        both read the same pre-fill aggregates and the last writer erases the
        other fill (lost update). This pins the mutual-exclusion property
        deterministically: the first fill is parked INSIDE its critical
        section (trade inserted, aggregates not yet written) while the second
        is launched — the second must not reach the aggregate update until
        the first completes, and both fills must land in the final aggregates.
        Removing the per-order lock in _handle_order_filled fails the
        call-count assertion (the second fill runs to completion during the
        pause). The real update logic still executes — the wrapper only
        injects scheduling."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)

        real_update = OrderRepository.update_order_fill
        first_entered = asyncio.Event()
        release_first = asyncio.Event()
        calls = []

        async def paused_update(repo_self, *args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                first_entered.set()
                await release_first.wait()
            return await real_update(repo_self, *args, **kwargs)

        with patch.object(OrderRepository, "update_order_fill", new=paused_update):
            t1 = asyncio.ensure_future(recorder._handle_order_filled(
                fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1")))
            await asyncio.wait_for(first_entered.wait(), timeout=5)

            # First fill is mid-critical-section. A second DISTINCT fill
            # arrives now and gets ample opportunity to run.
            t2 = asyncio.ensure_future(recorder._handle_order_filled(
                fill_event("ord-1", price=200, amount=1, exchange_trade_id="T2")))
            for _ in range(50):
                await asyncio.sleep(0)

            # Serialization property: the second fill must NOT have entered
            # the critical section while the first holds the per-order lock.
            assert len(calls) == 1

            release_first.set()
            await asyncio.gather(t1, t2)

        # Both fills counted exactly once — no lost update.
        order = await fetch_order(db)
        assert float(order.filled_amount) == 2.0
        assert float(order.average_fill_price) == 150.0  # VWAP, not last price
        assert order.status == "FILLED"
        assert len(await fetch_trades(db)) == 2

    @pytest.mark.asyncio
    async def test_a_fill_adds_to_what_another_process_recorded(self, tmp_path):
        """The per-order lock only holds inside one process. Here the order is loaded, another
        connection records a fill, and then this session records its own: the locked read must
        see the row as it is now, and not the order that the session still remembers."""
        db = RealSqliteDBManager(tmp_path / "shared.db")
        await seed_order(db, amount=2)

        async with db.get_session_context() as session:
            repo = OrderRepository(session)
            remembered = await repo.get_order_by_client_id("ord-1")
            assert remembered.filled_amount == 0
            async with db.get_session_context() as other_process:
                await OrderRepository(other_process).update_order_fill(
                    "ord-1", Decimal("1"), Decimal("100"), fee_paid=Decimal("1"))
            await repo.update_order_fill("ord-1", Decimal("1"), Decimal("200"), fee_paid=Decimal("2"))

        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("FILLED", 2.0)
        assert (float(order.average_fill_price), float(order.fee_paid)) == (150.0, 3.0)

    @pytest.mark.asyncio
    async def test_the_order_is_locked_before_the_trade_is_inserted(self, db):
        """On PostgreSQL the insert of a trade takes a KEY SHARE lock on its order. Two processes
        that both hold it and then ask for FOR UPDATE stop each other, and one fill is lost.
        SQLite has no row locks, so this looks at the statements and their order."""
        await seed_order(db, amount=2)
        statements = []
        sqlalchemy_event.listen(db._sessionmaker, "do_orm_execute", lambda state: statements.append(
            "INSERT" if state.is_insert else str(state.statement.compile(dialect=postgresql.dialect()))))

        await make_recorder(db)._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))

        assert "FROM orders" in statements[0] and statements[0].endswith("FOR UPDATE")
        assert statements.index("INSERT") > 0


# ===========================================================================
# Quantities stay exact (API-1.3)
# ===========================================================================

class TestExactQuantities:
    LARGE = Decimal("1000000000")
    SMALL = Decimal("0.00000001")  # a float of the size of LARGE has steps of 0.0000001

    @pytest.mark.asyncio
    async def test_a_small_fill_of_a_large_order_is_not_lost_in_the_total(self, db):
        """SQLite stores floats, so this looks at the order that is handed to the database."""
        await seed_order(db, amount=2 * self.LARGE)
        async with db.get_session_context() as session:
            repo = OrderRepository(session)
            await repo.update_order_fill("ord-1", self.LARGE, Decimal("100"))
            order = await repo.update_order_fill("ord-1", self.SMALL, Decimal("100"))
            assert order.filled_amount == self.LARGE + self.SMALL

    @pytest.mark.asyncio
    async def test_the_recorder_hands_over_exact_amounts(self, db):
        amount = self.LARGE + self.SMALL
        written = {}
        real_create, real_insert = OrderRepository.create_order, TradeRepository.insert_trade_if_new

        async def create_order(repo_self, order_data):
            written["order"] = order_data["amount"]
            return await real_create(repo_self, order_data)

        async def insert_trade_if_new(repo_self, trade_data):
            written["trade"] = trade_data["amount"]
            return await real_insert(repo_self, trade_data)

        recorder = make_recorder(db)
        with patch.object(OrderRepository, "create_order", new=create_order), \
                patch.object(TradeRepository, "insert_trade_if_new", new=insert_trade_if_new):
            await recorder._handle_order_created(
                created_event("ord-1", amount=amount, exchange_order_id="EX-1"), TradeType.BUY)
            await recorder._handle_order_filled(
                fill_event("ord-1", price=100, amount=amount, exchange_trade_id="T1"))

        assert written == {"order": amount, "trade": amount}

    @pytest.mark.asyncio
    async def test_fills_that_a_float_cannot_hold_add_up_to_the_amount(self, db):
        """0.1 + 0.2 comes back from a float as 0.299999999999999989. As in rows of older
        builds, that is 0.3: with 0.7 more the order of 1 is filled."""
        await seed_order(db, amount=1)
        recorder = make_recorder(db)
        for number, amount in enumerate(("0.1", "0.2", "0.7")):
            await recorder._handle_order_filled(
                fill_event("ord-1", price=100, amount=amount, exchange_trade_id=f"T{number}"))

        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("FILLED", 1.0)

    @pytest.mark.parametrize("filled, amount, covered", [
        ("0.1", "0.100000000000000006", True),  # the order was written by an older build
        ("0.299999999999999989", "0.3", True),  # the fills were
        ("0.3", "0.300000000000000001", False),
        ("1000000000", "1000000000.00000001", False),
        ("1999999999", "2000000000", False),
    ])
    def test_only_the_trace_of_a_float_is_not_a_missing_fill(self, filled, amount, covered):
        order = SimpleNamespace(filled_amount=Decimal(filled), amount=Decimal(amount))
        assert OrdersRecorder._recorded_fills_cover_amount(order) is covered


# ===========================================================================
# An unknown fee is missing, not zero (API-1.3)
# ===========================================================================

# A flat fee in a token that has no rate, on a recorder without a connector to ask:
# the calculation of the engine and the fallback of the recorder both fail.
UNKNOWN_FEE = AddedToCostTradeFee(flat_fees=[TokenAmount(token="NORATE", amount=Decimal("0.1"))])
ONE_PERCENT = AddedToCostTradeFee(percent=Decimal("0.01"))


class TestUnknownFee:

    @pytest.mark.asyncio
    async def test_unknown_fee_leaves_the_order_without_a_fee(self, db, caplog):
        await seed_order(db, amount=2)

        with caplog.at_level(logging.WARNING, logger="services.orders_recorder"):
            await make_recorder(db)._handle_order_filled(
                fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1", fee=UNKNOWN_FEE))

        order = await fetch_order(db)
        assert order.fee_paid is None
        assert order.fee_currency is None
        assert float(order.filled_amount) == 1.0  # the fill itself is recorded
        assert any("ord-1" in w and "not known" in w for w in recorder_warnings(caplog))

        # trades.fee_paid is NOT NULL and this phase changes no table: 0 without a currency.
        [trade] = await fetch_trades(db)
        assert Trade.__table__.c.fee_paid.nullable is False
        assert (float(trade.fee_paid), trade.fee_currency) == (0.0, None)

    @pytest.mark.asyncio
    async def test_a_fee_that_is_not_a_number_is_unknown(self, db):
        await seed_order(db, amount=2)

        with patch.object(AddedToCostTradeFee, "fee_amount_in_token", return_value=Decimal("NaN")):
            await make_recorder(db)._handle_order_filled(
                fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))

        order = await fetch_order(db)
        assert (order.fee_paid, order.fee_currency) == (None, None)
        [trade] = await fetch_trades(db)
        assert (float(trade.fee_paid), trade.fee_currency) == (0.0, None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fees", [(UNKNOWN_FEE, ONE_PERCENT), (ONE_PERCENT, UNKNOWN_FEE)],
                             ids=["unknown_first", "unknown_last"])
    async def test_one_unknown_fee_makes_the_total_unknown(self, db, fees):
        """The fee of the other fill alone would look like the fee of the whole order."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)

        for number, fee in enumerate(fees):
            await recorder._handle_order_filled(
                fill_event("ord-1", price=100, amount=1, exchange_trade_id=f"T{number}", fee=fee))

        order = await fetch_order(db)
        assert order.fee_paid is None
        assert order.status == "FILLED"
        # The known fee (1% of 100) is still on its trade.
        assert sorted((float(t.fee_paid), t.fee_currency) for t in await fetch_trades(db)) == [
            (0.0, None), (1.0, "USDT")]

    @pytest.mark.asyncio
    async def test_a_fill_without_a_fee_is_zero_and_not_unknown(self, db, caplog):
        await seed_order(db, amount=2)
        recorder = make_recorder(db)

        with caplog.at_level(logging.WARNING, logger="services.orders_recorder"):
            await recorder._handle_order_filled(
                fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        order = await fetch_order(db)
        assert (order.fee_paid, order.fee_currency) == (0, "USDT")
        assert recorder_warnings(caplog) == []

        await recorder._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T2", fee=ONE_PERCENT))
        assert float((await fetch_order(db)).fee_paid) == 1.0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_fee, expected", [
        (ONE_PERCENT, 2.0),  # 1% of 200, by the engine
        (UNKNOWN_FEE, 0.5),  # 0.1 NORATE at 5 USDT, by the fallback of the recorder
    ], ids=["engine", "fallback"])
    async def test_known_fees_add_up_once(self, db, second_fee, expected):
        await seed_order(db, amount=3)
        recorder = make_recorder(db)
        recorder._connector = SimpleNamespace(_get_last_traded_price=AsyncMock(return_value=5.0))
        first = fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1", fee=ONE_PERCENT)

        await recorder._handle_order_filled(first)
        await recorder._handle_order_filled(
            fill_event("ord-1", price=200, amount=1, exchange_trade_id="T2", fee=second_fee))
        await recorder._handle_order_filled(first)

        assert [(float(t.fee_paid), t.fee_currency) for t in await fetch_trades(db)] == [
            (1.0, "USDT"), (expected, "USDT")]
        order = await fetch_order(db)
        assert (float(order.fee_paid), order.fee_currency) == (1.0 + expected, "USDT")


# ===========================================================================
# Order of the events: creation, fill, completion (API-1.3)
# ===========================================================================

async def start_connector(db, connector):
    """The real creation of a trading connector: load its orders, record its events, poll once."""
    with patch.object(unified_connector_service.AllConnectorSettings, "get_connector_settings", return_value={}):
        service = UnifiedConnectorService(secrets_manager=None, db_manager=db)
    service._create_trading_connector = MagicMock(return_value=connector)
    service._initialize_metrics = MagicMock()  # telemetry
    await service.get_trading_connector(ACCOUNT, CONNECTOR)
    await finish_tasks(service._orders_recorders[f"{ACCOUNT}:{CONNECTOR}"])
    return service


def track_orders(connector, polled_state=None, exchange_state=None):
    """Give the connector the REAL order tracker and event bus of the engine. Its first status
    poll gets ``polled_state`` for "ord-1", or no answer; the question of the reconciliation
    gets ``exchange_state``."""
    bus = PubSub()
    connector.add_listener = bus.add_listener
    connector.trigger_event = bus.trigger_event
    connector.current_timestamp = TS
    tracker = ClientOrderTracker(connector=connector)
    tracker.TRADE_FILLS_WAIT_TIMEOUT = 0.01  # how long it waits for the fills of a filled order
    connector.in_flight_orders = tracker.active_orders

    async def first_poll():
        if polled_state is not None:
            await tracker.process_order_update(OrderUpdate(
                trading_pair=PAIR, update_timestamp=TS, new_state=polled_state,
                client_order_id="ord-1", exchange_order_id="EX-1"))

    connector._update_order_status = first_poll
    connector._request_order_status = AsyncMock(return_value=SimpleNamespace(new_state=exchange_state))
    connector._is_order_not_found_during_status_update_error = lambda exc: False


class TestCompletion:

    async def _complete_after_a_lost_fill(self, db, recorder):
        """1 of 2 is recorded, the transaction of the second fill fails, the order completes."""
        await seed_order(db, amount=2)
        await recorder._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        lost = fill_event("ord-1", price=200, amount=1, exchange_trade_id="T2")
        with patch.object(OrderRepository, "update_order_fill",
                          new=AsyncMock(side_effect=RuntimeError("injected crash"))):
            await recorder._handle_order_filled(lost)
        await recorder._handle_order_completed(completed_event("ord-1", amount=2))
        return lost

    @pytest.mark.asyncio
    async def test_completion_after_a_lost_fill_does_not_fill_the_order(self, db, caplog):
        recorder = make_recorder(db)
        with caplog.at_level(logging.WARNING, logger="services.orders_recorder"):
            lost = await self._complete_after_a_lost_fill(db, recorder)

        order = await fetch_order(db)
        assert order.status == "PARTIALLY_FILLED"
        assert float(order.filled_amount) == 1.0
        assert order.exchange_order_id == "EX-1"  # what the start-up needs to ask the exchange
        assert any("ord-1" in w and "a fill is missing" in w for w in recorder_warnings(caplog))

        # The lost fill is delivered again: now the order is filled, with the right average.
        await recorder._handle_order_filled(lost)
        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("FILLED", 2.0)
        assert float(order.average_fill_price) == 150.0
        assert len(await fetch_trades(db)) == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("polled_state", [None, OrderState.FILLED],
                             ids=["still_tracked", "retired_by_the_first_poll"])
    async def test_the_reconciliation_at_the_start_settles_it(self, db, mock_connector, polled_state):
        """The first status poll of the new connector may already retire the order. Its fill is
        still missing, so that completion does not fill it either; the reconciliation does."""
        await self._complete_after_a_lost_fill(db, make_recorder(db))
        track_orders(mock_connector, polled_state=polled_state, exchange_state=OrderState.FILLED)

        service = await start_connector(db, mock_connector)
        assert list(mock_connector.in_flight_orders) == (["ord-1"] if polled_state is None else [])
        assert (await fetch_order(db)).status == "PARTIALLY_FILLED"

        summary = await service.reconcile_active_orders()

        assert summary["reconciled_terminal"] == 1
        order = await fetch_order(db)
        assert order.status == "FILLED"
        assert float(order.filled_amount) == 1.0  # no fill is made up
        assert list(mock_connector.in_flight_orders) == []

    @pytest.mark.asyncio
    async def test_the_reconciliation_leaves_an_order_that_the_first_poll_settled(self, db, mock_connector):
        await seed_order(db, amount=1)
        track_orders(mock_connector, polled_state=OrderState.CANCELED, exchange_state=OrderState.FAILED)

        service = await start_connector(db, mock_connector)
        summary = await service.reconcile_active_orders()

        assert (await fetch_order(db)).status == "CANCELLED"
        mock_connector._request_order_status.assert_not_awaited()
        assert summary["reconciled_terminal"] == 0

    @pytest.mark.asyncio
    async def test_the_reconciliation_tracks_an_order_again_that_is_still_open(self, db, mock_connector):
        """The connector let go of the order, but the exchange has it on the book."""
        await seed_order(db, amount=1)
        track_orders(mock_connector, exchange_state=OrderState.OPEN)
        service = await start_connector(db, mock_connector)
        mock_connector.in_flight_orders.clear()

        summary = await service.reconcile_active_orders()

        assert summary["still_open"] == 1
        assert mock_connector.in_flight_orders["ord-1"].current_state == OrderState.OPEN
        assert (await fetch_order(db)).status == "OPEN"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("amount, recorded", [
        ("2000000000", "1999999999"), ("1000000000.1234568", "1000000000.1234567")])
    async def test_a_missing_fill_is_not_too_small_to_count(self, db, caplog, amount, recorded):
        await seed_order(db, amount=Decimal(amount))
        recorder = make_recorder(db)
        await recorder._handle_order_filled(
            fill_event("ord-1", price=1, amount=recorded, exchange_trade_id="T1"))

        with caplog.at_level(logging.WARNING, logger="services.orders_recorder"):
            await recorder._handle_order_completed(completed_event("ord-1", amount=amount))

        assert (await fetch_order(db)).status == "PARTIALLY_FILLED"
        assert any("ord-1" in w and "a fill is missing" in w for w in recorder_warnings(caplog))

    @pytest.mark.asyncio
    async def test_completion_waits_for_the_fill_before_it(self, db, caplog):
        """The connector delivers the last fill and the completion in one go. The
        completion must not look at the order while that fill is still being written."""
        await seed_order(db, amount=1)
        recorder = make_recorder(db)
        real_update = OrderRepository.update_order_fill

        async def slow_update(repo_self, *args, **kwargs):
            for _ in range(20):
                await asyncio.sleep(0)
            return await real_update(repo_self, *args, **kwargs)

        with caplog.at_level(logging.WARNING, logger="services.orders_recorder"):
            with patch.object(OrderRepository, "update_order_fill", new=slow_update):
                recorder._did_fill_order(0, None, fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
                recorder._did_complete_order(0, None, completed_event("ord-1", amount=1))
                await recorder.stop()

        assert recorder_warnings(caplog) == []
        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("FILLED", 1.0)


class TestFillAndCreation:

    @pytest.mark.asyncio
    async def test_fill_waits_for_the_creation_before_it(self, db):
        """An order that is filled at once: the fill must find the row that the creation
        is still writing. Without the lock the fill was dropped as one of an unknown order."""
        recorder = make_recorder(db)
        real_create = OrderRepository.create_order

        async def slow_create(repo_self, order_data):
            for _ in range(20):
                await asyncio.sleep(0)
            return await real_create(repo_self, order_data)

        with patch.object(OrderRepository, "create_order", new=slow_create):
            recorder._did_create_order(0, None, created_event("ord-1", amount=1, exchange_order_id="EX-1"))
            recorder._did_fill_order(0, None, fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
            await recorder.stop()

        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("FILLED", 1.0)
        assert order.exchange_order_id == "EX-1"
        assert len(await fetch_trades(db)) == 1

    @pytest.mark.asyncio
    async def test_fill_delivered_before_the_creation_is_recorded(self, db):
        """The user stream can be faster than the reply to the order request. The connector
        tracks the order from the moment it is sent, and may have let go of it before the
        recorder's task runs."""
        recorder = make_recorder(db)
        recorder._connector = SimpleNamespace(in_flight_orders={"ord-1": tracked_order("ord-1", amount=2)})

        recorder._did_fill_order(0, None, fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        recorder._connector.in_flight_orders.clear()
        recorder._did_create_order(0, None, created_event("ord-1", amount=2, exchange_order_id="EX-1"))
        await finish_tasks(recorder)

        order = await fetch_order(db)
        assert (order.account_name, order.connector_name, order.trade_type) == (ACCOUNT, CONNECTOR, "BUY")
        assert (order.status, float(order.filled_amount), float(order.amount)) == ("PARTIALLY_FILLED", 1.0, 2.0)
        assert order.exchange_order_id == "EX-1"
        [trade] = await fetch_trades(db)
        assert trade.order_id == order.id

    @pytest.mark.asyncio
    async def test_fill_after_a_failed_creation_keeps_the_exchange_order_id(self, db):
        """Nothing else may bring the id before the next start, which needs it to ask the
        exchange about the order."""
        recorder = make_recorder(db)
        recorder._connector = SimpleNamespace(in_flight_orders={
            "ord-1": tracked_order("ord-1", amount=2, state=OrderState.OPEN, exchange_order_id="EX-1")})

        with patch.object(OrderRepository, "create_order", new=AsyncMock(side_effect=RuntimeError("injected crash"))):
            recorder._did_create_order(0, None, created_event("ord-1", amount=2, exchange_order_id="EX-1"))
            await finish_tasks(recorder)
        recorder._did_fill_order(0, None, fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await finish_tasks(recorder)

        order = await fetch_order(db)
        assert (order.status, float(order.filled_amount)) == ("PARTIALLY_FILLED", 1.0)
        assert order.exchange_order_id == "EX-1"

    async def _order_without_the_exchange_id(self, db, recorder):
        """A partial fill comes before the creation event, whose own write then fails."""
        recorder._connector = SimpleNamespace(in_flight_orders={"ord-1": tracked_order("ord-1", amount=3)})
        first = fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1")
        recorder._did_fill_order(0, None, first)
        await finish_tasks(recorder)
        with patch.object(OrderRepository, "get_order_by_client_id",
                          new=AsyncMock(side_effect=RuntimeError("injected crash"))):
            recorder._did_create_order(0, None, created_event("ord-1", amount=3, exchange_order_id="EX-1"))
            await finish_tasks(recorder)
        assert (await fetch_order(db)).exchange_order_id is None

        recorder._connector.in_flight_orders["ord-1"] = tracked_order(
            "ord-1", amount=3, state=OrderState.OPEN, exchange_order_id="EX-1")
        return first

    @pytest.mark.asyncio
    async def test_a_later_fill_adds_the_missing_exchange_order_id(self, db):
        recorder = make_recorder(db)
        await self._order_without_the_exchange_id(db, recorder)

        second = fill_event("ord-1", price=200, amount=1, exchange_trade_id="T2")
        # The id and the fill are one transaction: when the fill fails, the id is not stored.
        with patch.object(OrderRepository, "update_order_fill",
                          new=AsyncMock(side_effect=RuntimeError("injected crash"))):
            recorder._did_fill_order(0, None, second)
            await finish_tasks(recorder)
        assert (await fetch_order(db)).exchange_order_id is None

        recorder._did_fill_order(0, None, second)
        await finish_tasks(recorder)
        order = await fetch_order(db)
        assert order.exchange_order_id == "EX-1"
        assert (order.status, float(order.filled_amount)) == ("PARTIALLY_FILLED", 2.0)
        assert len(await fetch_trades(db)) == 2

    @pytest.mark.asyncio
    async def test_a_fill_that_is_delivered_again_adds_only_the_id(self, db):
        recorder = make_recorder(db)
        first = await self._order_without_the_exchange_id(db, recorder)

        recorder._did_fill_order(0, None, first)
        await finish_tasks(recorder)

        order = await fetch_order(db)
        assert order.exchange_order_id == "EX-1"
        assert float(order.filled_amount) == 1.0
        assert len(await fetch_trades(db)) == 1

    @pytest.mark.asyncio
    async def test_a_fill_can_bring_the_missing_exchange_order_id_itself(self, db):
        """The connector has let go of the order, so only the event knows the id."""
        await seed_order(db, amount=2)
        recorder = make_recorder(db)
        recorder._connector = SimpleNamespace(in_flight_orders={})
        fill = fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1", exchange_order_id="EX-1")

        for _ in range(2):  # the second delivery is a duplicate
            recorder._did_fill_order(0, None, fill)
            await finish_tasks(recorder)

        order = await fetch_order(db)
        assert order.exchange_order_id == "EX-1"
        assert (order.status, float(order.filled_amount)) == ("PARTIALLY_FILLED", 1.0)
        assert len(await fetch_trades(db)) == 1

    @pytest.mark.asyncio
    async def test_a_fill_never_replaces_an_exchange_order_id(self, db):
        recorder = make_recorder(db)
        await recorder._handle_order_created(
            created_event("ord-1", amount=2, exchange_order_id="EX-1"), TradeType.BUY)
        recorder._connector = SimpleNamespace(in_flight_orders={
            "ord-1": tracked_order("ord-1", amount=2, state=OrderState.OPEN, exchange_order_id="EX-2")})

        recorder._did_fill_order(0, None, fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await finish_tasks(recorder)

        order = await fetch_order(db)
        assert (order.exchange_order_id, float(order.filled_amount)) == ("EX-1", 1.0)


class TestSameExchangeOrderId:

    @pytest.mark.asyncio
    async def test_two_accounts_with_the_same_exchange_order_id_stay_apart(self, db):
        recorders = {}
        for account, order_id in (("acct-1", "ord-1"), ("acct-2", "ord-2")):
            recorders[account] = make_recorder(db, account=account)
            await recorders[account]._handle_order_created(
                created_event(order_id, amount=1, exchange_order_id="EX-1"), TradeType.BUY)

        # Only the order of the first account is filled and completed.
        await recorders["acct-1"]._handle_order_filled(
            fill_event("ord-1", price=100, amount=1, exchange_trade_id="T1"))
        await recorders["acct-1"]._handle_order_completed(completed_event("ord-1", amount=1))
        untouched = await fetch_order(db, "ord-2")
        assert (untouched.status, float(untouched.filled_amount)) == ("OPEN", 0.0)

        await recorders["acct-2"]._handle_order_filled(
            fill_event("ord-2", price=200, amount=1, exchange_trade_id="T2"))

        for account, order_id, price in (("acct-1", "ord-1", 100.0), ("acct-2", "ord-2", 200.0)):
            order = await fetch_order(db, order_id)
            assert (order.account_name, order.exchange_order_id, order.status) == (account, "EX-1", "FILLED")
            assert (float(order.filled_amount), float(order.average_fill_price)) == (1.0, price)


# ===========================================================================
# The active order states are defined once (API-1.3)
# ===========================================================================

class TestActiveOrderStates:
    # Written out and not taken from the code under test.
    ACTIVE = {"SUBMITTED", "OPEN", "PARTIALLY_FILLED", "PENDING_CANCEL"}
    CLOSED = {"FILLED", "CANCELLED", "FAILED"}

    @pytest.mark.asyncio
    async def test_the_query_and_the_summary_count_the_same_orders(self, db):
        for status in self.ACTIVE | self.CLOSED:
            await seed_order(db, client_order_id=f"ord-{status}", status=status)

        async with db.get_session_context() as session:
            repo = OrderRepository(session)
            active = await repo.get_active_orders(account_name=ACCOUNT)
            summary = await repo.get_orders_summary(account_name=ACCOUNT)

        assert {order.status for order in active} == self.ACTIVE
        assert (summary["active_orders"], summary["total_orders"]) == (4, 7)

    @pytest.mark.asyncio
    async def test_retirement_does_not_confirm_while_an_order_waits_for_cancellation(self, db, tmp_path):
        """It does not go by this table: a bot writes its orders elsewhere (API-3.2). The table shows no
        active order, and the exchange still has one whose cancellation is under way."""
        await seed_order(db, client_order_id="ord-done", status="FILLED")
        make_instance(tmp_path, "bot1", ACCOUNT)
        exchange = StubExchange([open_order("HBOT-cancelling")])
        orchestrator = BotsOrchestrator.__new__(BotsOrchestrator)
        orchestrator.db_manager = db
        orchestrator.connector_service = SimpleNamespace(
            get_account_connectors=lambda account: {CONNECTOR: exchange} if account == ACCOUNT else {})
        deployed_with = {"controller_markets": [[CONNECTOR, "XMR-USDT"]]}
        evidence = dict(deployed_with)

        await orchestrator._await_zero_open_orders(
            ACCOUNT, str(tmp_path / "instances" / "bot1"), evidence,
            RetirementTimeouts(zero_open_orders_timeout=0, poll_interval=0))

        assert evidence == {**deployed_with, "open_orders_remaining": 1, "zero_open_orders_basis": "timeout"}

    @pytest.mark.asyncio
    async def test_every_active_state_survives_a_restart(self, db):
        """What the synchronisation writes is read back as the same state. PENDING_CANCEL
        was written and came back as an order that is still being created."""
        assert set(ACTIVE_ORDER_STATUSES) == self.ACTIVE
        for status in self.ACTIVE:
            await seed_order(db, client_order_id=f"ord-{status}", status=status)
        service = UnifiedConnectorService.__new__(UnifiedConnectorService)
        service.db_manager = db
        connector = SimpleNamespace(in_flight_orders={})

        await service._load_existing_orders(connector, ACCOUNT, CONNECTOR)

        states = {order_id: order.current_state for order_id, order in connector.in_flight_orders.items()}
        assert states == {
            "ord-SUBMITTED": OrderState.PENDING_CREATE,
            "ord-OPEN": OrderState.OPEN,
            "ord-PARTIALLY_FILLED": OrderState.PARTIALLY_FILLED,
            "ord-PENDING_CANCEL": OrderState.PENDING_CANCEL,
        }
        for order_id, state in states.items():
            assert f"ord-{service._map_order_state_to_status(state)}" == order_id

    @pytest.mark.asyncio
    async def test_the_live_endpoint_leaves_out_finished_orders(self):
        """A finished order stays with the connector until the next clean-up."""
        orders = {state.name: tracked_order(state.name, amount=1, state=state) for state in OrderState}
        connectors = SimpleNamespace(get_all_trading_connectors=lambda: {
            ACCOUNT: {CONNECTOR: SimpleNamespace(in_flight_orders=orders)}})

        response = await trading.get_active_orders(ActiveOrderFilterRequest(), connector_service=connectors)

        assert {order["order_id"]: order["status"] for order in response.data} == {
            "PENDING_CREATE": "SUBMITTED",
            "PENDING_APPROVAL": "SUBMITTED",
            "APPROVED": "SUBMITTED",
            "CREATED": "SUBMITTED",
            "OPEN": "OPEN",
            "PARTIALLY_FILLED": "PARTIALLY_FILLED",
            "PENDING_CANCEL": "PENDING_CANCEL",
        }


# ===========================================================================
# Startup migration — pre-existing trades tables gain the dedup constraint
# ===========================================================================

class TestStartupMigration:

    def test_legacy_trades_table_gains_scoped_unique_index(self, tmp_path):
        """Run the REAL production migration path against the trades table as
        it exists on the DEPLOYED database (the alembic baseline, which has no
        scoped identity columns): the new columns appear, the scoped unique
        index actually rejects a duplicate triple, and NULL-id rows (legacy +
        id-less fills) never collide.

        Phase 9 (CDX-013) replaced this phase's ad-hoc startup ALTERs +
        CREATE UNIQUE INDEX with alembic revision 0002, so the migration under
        test is now that revision — same guarantee, versioned.
        """
        from alembic import command

        from database.migration_state import BASELINE_REVISION, alembic_config

        url = f"sqlite:///{(tmp_path / 'legacy.db').as_posix()}"
        command.upgrade(alembic_config(url), BASELINE_REVISION)
        engine = create_engine(url)

        with engine.begin() as conn:
            # The deployed trades table genuinely lacks the scoped identity.
            cols = {c["name"] for c in inspect(engine).get_columns("trades")}
            assert not ({"account_name", "connector_name", "exchange_trade_id"} & cols)
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid) "
                "VALUES (1, 'legacy-1', '2026-01-01 00:00:00', 'XMR-USDT', 'BUY', 1, 100, 0)"
            ))

        command.upgrade(alembic_config(url), "head")

        with engine.begin() as conn:
            # Legacy row survived with NULL scoped identity.
            row = conn.execute(text(
                "SELECT account_name, connector_name, exchange_trade_id "
                "FROM trades WHERE trade_id='legacy-1'"
            )).fetchone()
            assert row == (None, None, None)

            # The scoped unique index exists on the migrated table.
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid, account_name, connector_name,"
                " exchange_trade_id) "
                "VALUES (1, 'n-1', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                " 'acct-1', 'nonkyc', 'T1')"
            ))

            # CDX-R02: the index is the FULL triple — the same account and
            # exchange id under a DIFFERENT connector is a legitimate distinct
            # fill and must insert (a two-column (account, exchange_trade_id)
            # index would reject it here).
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid, account_name, connector_name,"
                " exchange_trade_id) "
                "VALUES (1, 'n-1b', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                " 'acct-1', 'other-dex', 'T1')"
            ))

        # ... and it is ENFORCED: a duplicate scoped triple is rejected
        # (own transaction — the IntegrityError poisons it).
        with pytest.raises(IntegrityError):
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                    " trade_type, amount, price, fee_paid, account_name, connector_name,"
                    " exchange_trade_id) "
                    "VALUES (1, 'n-2', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                    " 'acct-1', 'nonkyc', 'T1')"
                ))

        # A second NULL-id row inserts fine (NULLs distinct — legacy data and
        # id-less fills can never violate the new index).
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid) "
                "VALUES (1, 'legacy-2', '2026-01-02 00:00:00', 'XMR-USDT', 'BUY', 1, 100, 0)"
            ))

    @pytest.mark.asyncio
    async def test_real_startup_path_refuses_db_without_the_scoped_index(self, tmp_path):
        """CDX-R03 under the phase 9 design: startup no longer installs the
        index (alembic does), so the guarantee that startup cannot serve
        WITHOUT it is now enforced by refusing to start on a database that has
        not been migrated. This runs the REAL production startup entrypoint
        (AsyncDatabaseManager.verify_schema_at_head) against a database at the
        deployed baseline — i.e. one whose trades table has no dedup index —
        and proves it refuses. Deleting the fatal check makes this fail.

        The engine is a thin awaitable facade over a real sync sqlite engine
        (no async sqlite driver in this env) — the real check runs for real.
        """
        from alembic import command

        from database.migration_state import (
            BASELINE_REVISION,
            MigrationStateError,
            alembic_config,
        )

        class RunSyncConnAdapter:
            def __init__(self, conn):
                self._conn = conn

            async def run_sync(self, fn, *args, **kwargs):
                return fn(self._conn, *args, **kwargs)

        class SyncEngineAdapter:
            def __init__(self, engine):
                self._engine = engine

            @asynccontextmanager
            async def connect(self):
                with self._engine.connect() as conn:
                    yield RunSyncConnAdapter(conn)

        url = f"sqlite:///{(tmp_path / 'unmigrated.db').as_posix()}"
        command.upgrade(alembic_config(url), BASELINE_REVISION)
        engine = create_engine(url)
        assert "uq_trade_scoped_exchange_trade_id" not in {
            i["name"] for i in inspect(engine).get_indexes("trades")
        }

        mgr = AsyncDatabaseManager.__new__(AsyncDatabaseManager)  # skip asyncpg-only __init__
        mgr.engine = SyncEngineAdapter(engine)
        with pytest.raises(MigrationStateError):
            await mgr.verify_schema_at_head()  # the REAL startup entrypoint

        # After the migration the same startup accepts the database, and the
        # dedup index it was refusing to serve without is now enforced.
        command.upgrade(alembic_config(url), "head")
        await mgr.verify_schema_at_head()
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid, account_name, connector_name,"
                " exchange_trade_id) "
                "VALUES (1, 's-1', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                " 'acct-1', 'nonkyc', 'T1')"
            ))
        with pytest.raises(IntegrityError):
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                    " trade_type, amount, price, fee_paid, account_name, connector_name,"
                    " exchange_trade_id) "
                    "VALUES (1, 's-2', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                    " 'acct-1', 'nonkyc', 'T1')"
                ))
