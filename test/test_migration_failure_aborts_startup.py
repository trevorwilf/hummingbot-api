"""A failed migration must stop the start, not just log a warning (CORR-121).

Upstream alters the tables at start-up. It used to log every failed ALTER and to go on, so
the API served on a schema without the column the ORM reads, and the failure came back as a
500 at run time. This fork changes the schema only with `alembic upgrade head`, before the
start, and the start compares revisions (`AsyncDatabaseManager.verify_schema_at_head`). What
these tests protect is the same: an upgrade that fails raises, names the table and the column,
records no revision, and the API refuses to start on what it left.

One rule is Alembic's own. Upstream decides column by column, so a duplicate column is a normal
second start. Alembic decides by revision: the repeated upgrade issues no statement, and a column
that is there without its revision is a failure like any other.

The real revisions run against a real SQLite file.

Run with: pytest test/test_migration_failure_aborts_startup.py -v --asyncio-mode=auto
"""
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace

import pytest
from alembic import command
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

from database.connection import AsyncDatabaseManager
from database.migration_state import MigrationStateError, alembic_config, get_current_revision, get_head_revision

BEFORE = "0004_purse_harvest_honesty"
ADDS_THE_COLUMN = "0005_upstream_tables"
ALTER = "ALTER TABLE gateway_clmm_positions ADD COLUMN position_rent_refunded NUMERIC(30, 18)"


class DuplicateColumnError(Exception):
    """Stands in for asyncpg.exceptions.DuplicateColumnError by name only."""


class _WrappedDriverError(Exception):
    """Stands in for SQLAlchemy's DBAPIError, which exposes the driver error via `.orig`."""

    def __init__(self, orig):
        super().__init__(str(orig))
        self.orig = orig


@pytest.fixture
def url(tmp_path):
    """A database at the revision before the one that adds the column."""
    url = f"sqlite:///{(tmp_path / 'api.db').as_posix()}"
    command.upgrade(alembic_config(url), BEFORE)
    return url


@pytest.fixture
def read_only(url):
    """The database user may read and not write; SQLite itself refuses the statement."""
    def forbid_writes(dbapi_connection, connection_record):
        dbapi_connection.execute("PRAGMA query_only = ON")

    event.listen(Engine, "connect", forbid_writes)
    yield
    event.remove(Engine, "connect", forbid_writes)


@contextmanager
def _every_schema_change_fails_with(failure):
    def refuse(conn, cursor, statement, parameters, context, executemany):
        if statement.split()[0].upper() in ("ALTER", "CREATE", "DROP"):
            raise failure

    event.listen(Engine, "before_cursor_execute", refuse)
    try:
        yield
    finally:
        event.remove(Engine, "before_cursor_execute", refuse)


def _upgrade(url):
    command.upgrade(alembic_config(url), "head")


def _revision(url):
    with create_engine(url).connect() as conn:
        return get_current_revision(conn)


def _manager(url):
    """The real manager over a sync engine: there is no async SQLite driver here."""
    engine = create_engine(url)

    @asynccontextmanager
    async def connect():
        with engine.connect() as conn:
            async def run_sync(fn):
                return fn(conn)

            yield SimpleNamespace(run_sync=run_sync)

    manager = AsyncDatabaseManager.__new__(AsyncDatabaseManager)
    manager.engine = SimpleNamespace(connect=connect)
    return manager


class TestAnUnexpectedFailureAbortsTheMigration:

    def test_a_generic_failure_raises_instead_of_returning(self, url, read_only):
        with pytest.raises(OperationalError, match="readonly"):
            _upgrade(url)

        assert _revision(url) == BEFORE

    def test_the_raised_error_names_the_table_and_the_column(self, url, read_only):
        with pytest.raises(OperationalError) as excinfo:
            _upgrade(url)

        assert "gateway_clmm_positions" in str(excinfo.value)
        assert "position_rent_refunded" in str(excinfo.value)


class TestADuplicateColumnIsStillSwallowed:
    """A second upgrade finds the columns there. It asks the revision and does not touch them."""

    def test_a_wrapped_asyncpg_duplicate_column_error_does_not_raise(self, url):
        failure = _WrappedDriverError(DuplicateColumnError('column "position_rent_refunded" already exists'))

        with _every_schema_change_fails_with(failure), pytest.raises(_WrappedDriverError):
            _upgrade(url)  # the first upgrade does alter the table, so it meets the error

        _upgrade(url)
        with _every_schema_change_fails_with(failure):
            _upgrade(url)  # must not raise

    def test_a_plain_already_exists_message_does_not_raise(self, url):
        _upgrade(url)
        with pytest.raises(OperationalError, match="duplicate column"), create_engine(url).begin() as conn:
            conn.execute(text(ALTER))  # what a second ALTER would meet

        _upgrade(url)  # must not raise

        assert _revision(url) == get_head_revision()

    def test_a_column_that_is_there_without_its_revision_is_a_failure(self, url):
        """Somebody else altered the table. Whether it is what the revision builds is not known."""
        with create_engine(url).begin() as conn:
            conn.execute(text(ALTER))

        with pytest.raises(OperationalError, match="duplicate column"):
            _upgrade(url)

        assert _revision(url) == BEFORE


class TestCreateTablesPropagatesTheFailure:

    async def test_startup_aborts_rather_than_logging_and_returning(self, url, read_only):
        with pytest.raises(OperationalError):
            _upgrade(url)

        with pytest.raises(MigrationStateError) as excinfo:
            await _manager(url).verify_schema_at_head()

        assert f"at alembic revision '{BEFORE}'" in str(excinfo.value)
        assert ADDS_THE_COLUMN in str(excinfo.value)
