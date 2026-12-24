"""Phase 9 (CDX-013): versioned migrations + fatal migration state.

Covers, against REAL sqlite databases driven by the REAL alembic scaffold
(no mocked alembic, no mocked schema — every CREATE/ALTER executes):

  * `alembic upgrade head` on an empty database builds the whole schema, and
    the result matches database/models.py exactly (autogenerate parity).
  * The baseline (0001) is the DEPLOYED pre-phase-7/8 schema and deliberately
    does NOT carry the phase 7/8 columns, so a stamped production database is
    BEHIND head and the fatal check makes it apply 0002 rather than silently
    running without the retirement evidence columns or the fill dedup index.
  * Revision 0005 brings upstream's tables to a database at 0004, changes no row
    that is there, and is removed again only while it holds nothing.
  * The startup check is fatal when the alembic_version table is absent, when
    the database is behind head, and when the check cannot be performed at
    all; it passes only at head. Exercised through the REAL startup entrypoint
    (AsyncDatabaseManager.verify_schema_at_head), not a helper.
  * The dead `_drop_hummingbot_tables` DROPs and the ad-hoc startup ALTERs are
    gone and unreferenced, and startup no longer builds schema with create_all.

Test authenticity: expectations come from the spec (the phase brief and the
engine's stack invocation), not from running the implementation. The env has
no async sqlite driver, so the async startup surface is adapted onto a real
sync sqlite Connection (the pattern established in test_retirement_fsm.py) —
the real check function runs against a real database.
"""
import asyncio
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tomllib
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic import command, op
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateIndex, CreateTable

from database import baseline_adoption
from database.baseline_adoption import needs_baseline_stamp
from database.connection import AsyncDatabaseManager
from database.migration_state import (
    BASELINE_REVISION,
    MigrationStateError,
    alembic_config,
    check_schema_at_head,
    get_current_revision,
    get_head_revision,
)
from database.models import Base

REPO_ROOT = Path(__file__).resolve().parents[1]

# The phase 7/8 schema. The DEPLOYED image (rev b3aad361) has none of it: it
# must be absent at the baseline and present at head, or `alembic stamp
# 0001_baseline` on production would claim "up to date" while these are
# missing. Spec-derived, not implementation-derived.
PHASE_78_BOT_RUN_COLUMNS = {"retirement_status", "retirement_evidence"}
PHASE_78_TRADE_COLUMNS = {"account_name", "connector_name", "exchange_trade_id"}
DEDUP_INDEX = "uq_trade_scoped_exchange_trade_id"

DEPLOYED_REVISION = "0004_purse_harvest_honesty"  # the last one before the merge of upstream
UPSTREAM_REVISION = "0005_upstream_tables"
UPSTREAM_TABLES = {
    "gateway_amm_positions", "gateway_amm_events", "executor_performance_snapshots", "request_idempotency",
}

# Every table and column at 0004, written down by hand. A column that is added to a released
# revision reaches an empty database and never the owner's; only this list shows it.
SCHEMA_AT_0004 = {
    "account_states": "id timestamp account_name connector_name",
    "token_states": "id account_state_id token units price value available_units",
    "orders": "id client_order_id exchange_order_id created_at updated_at account_name connector_name trading_pair"
              " trade_type order_type amount price status filled_amount average_fill_price fee_paid fee_currency"
              " error_message",
    "trades": "id order_id trade_id account_name connector_name exchange_trade_id timestamp trading_pair trade_type"
              " amount price fee_paid fee_currency",
    "position_snapshots": "id account_name connector_name trading_pair timestamp side exchange_size entry_price"
                          " mark_price unrealized_pnl percentage_pnl leverage initial_margin maintenance_margin"
                          " cumulative_funding_fees fee_currency calculated_size calculated_entry_price"
                          " size_difference exchange_position_id is_reconciled",
    "funding_payments": "id funding_payment_id timestamp account_name connector_name trading_pair funding_rate"
                        " funding_payment fee_currency position_size position_side exchange_funding_id",
    "bot_runs": "id bot_name instance_name deployed_at strategy_type strategy_name config_name stopped_at"
                " deployment_status run_status retirement_status retirement_evidence deployment_config final_status"
                " account_name image_version error_message",
    "gateway_swaps": "id transaction_hash timestamp network connector wallet_address trading_pair base_token"
                     " quote_token side input_amount output_amount price slippage_pct gas_fee gas_token status"
                     " pool_address quote_id error_message",
    "gateway_clmm_positions": "id position_address pool_address network connector wallet_address trading_pair"
                              " base_token quote_token created_at closed_at status lower_price upper_price"
                              " lower_bin_id upper_bin_id entry_price current_price initial_base_token_amount"
                              " initial_quote_token_amount position_rent base_token_amount quote_token_amount"
                              " in_range percentage base_fee_collected quote_fee_collected base_fee_pending"
                              " quote_fee_pending last_updated",
    "gateway_clmm_events": "id position_id transaction_hash timestamp event_type base_token_amount"
                           " quote_token_amount base_fee_collected quote_fee_collected gas_fee gas_token status"
                           " error_message",
    "controller_performance_snapshots": "id timestamp bot_name controller_id status performance custom_info",
    "executors": "id executor_id executor_type account_name connector_name trading_pair controller_id created_at"
                 " closed_at status close_type net_pnl_quote net_pnl_pct cum_fees_quote filled_amount_quote"
                 " error_log config final_state",
    "executor_orders": "id executor_id client_order_id exchange_order_id order_type trade_type amount price status"
                       " filled_amount average_fill_price created_at updated_at",
    "position_holds": "id account_name connector_name trading_pair controller_id buy_amount_base buy_amount_quote"
                      " sell_amount_base sell_amount_quote realized_pnl_quote cum_fees_quote executor_ids status"
                      " created_at last_updated cleared_at",
    "purse_snapshots": "id controller_id harvested_at source_instance_name source_bot_run_id purse_sha256 sequence"
                       " records_json derived_contributed derived_withdrawn derived_earned_realized"
                       " derived_earned_total derived_unrealized derived_drift reference_price_used"
                       " opening_basis_quality latest_epoch_id reanchor_count source_degraded",
}

# Upstream's list of ALTER statements at start-up, and the revision that has the column here.
UPSTREAM_STARTUP_ALTERS = {
    ("executors", "controller_id"): BASELINE_REVISION,
    ("executors", "error_log"): BASELINE_REVISION,
    ("position_holds", "cum_fees_quote"): BASELINE_REVISION,
    ("gateway_clmm_positions", "position_rent"): BASELINE_REVISION,
    ("gateway_clmm_positions", "position_rent_refunded"): UPSTREAM_REVISION,
    ("gateway_amm_positions", "position_rent"): UPSTREAM_REVISION,
    ("gateway_amm_positions", "position_rent_refunded"): UPSTREAM_REVISION,
}


# ---------------------------------------------------------------------------
# Real-DB plumbing
# ---------------------------------------------------------------------------

def db_url(tmp_path: Path) -> str:
    return f"sqlite:///{(tmp_path / 'api.db').as_posix()}"


def upgrade_to(tmp_path: Path, revision: str) -> str:
    """Run the REAL alembic upgrade against a real sqlite file."""
    url = db_url(tmp_path)
    command.upgrade(alembic_config(url), revision)
    return url


class RunSyncConnAdapter:
    """Awaitable facade over a sync Connection (no async sqlite driver here)."""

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


def startup_manager(url: str) -> AsyncDatabaseManager:
    """The real AsyncDatabaseManager over a real sqlite engine.

    __new__ skips the asyncpg-only __init__; every statement the startup check
    issues still executes against the real database.
    """
    mgr = AsyncDatabaseManager.__new__(AsyncDatabaseManager)
    mgr.engine = SyncEngineAdapter(create_engine(url))
    return mgr


# ===========================================================================
# upgrade head builds the schema
# ===========================================================================

class TestUpgradeBuildsSchema:

    def test_empty_database_upgrade_head_builds_full_schema(self, tmp_path):
        """Spec: an empty database + `alembic upgrade head` = the full schema."""
        url = upgrade_to(tmp_path, "head")
        tables = set(inspect(create_engine(url)).get_table_names())

        # Every table the models define must exist (expected set derived from
        # the model metadata = the schema's definition, not from the DB).
        assert set(Base.metadata.tables) <= tables
        assert "alembic_version" in tables

    def test_schema_at_head_matches_models_exactly(self, tmp_path):
        """Schema parity: autogenerate against a database at head is empty.

        This is what makes the baseline trustworthy — if a revision drifts from
        database/models.py in any column, type, index OR server default, this
        fails. compare_server_default is enabled explicitly (it is OFF by
        default in alembic); without it a wrong DEFAULT in a migration would
        slip past this "exact" check (CDX-R04).
        """
        url = upgrade_to(tmp_path, "head")
        with create_engine(url).connect() as conn:
            context = MigrationContext.configure(
                conn, opts={"compare_type": True, "compare_server_default": True}
            )
            diff = compare_metadata(context, Base.metadata)
        assert diff == [], f"schema at head drifted from models: {diff}"

    def test_head_is_single_and_baseline_is_its_root(self):
        """One linear head; the runbook's stamp target is a real revision."""
        script_head = get_head_revision()
        cfg = alembic_config()
        from alembic.script import ScriptDirectory

        script = ScriptDirectory.from_config(cfg)
        revs = list(script.walk_revisions())
        assert script_head == revs[0].revision
        assert {r.revision for r in revs} >= {BASELINE_REVISION}
        # The baseline is the root of the chain (nothing precedes it).
        base_rev = [r for r in revs if r.revision == BASELINE_REVISION][0]
        assert base_rev.down_revision is None


# ===========================================================================
# The baseline is the DEPLOYED schema — stamping it leaves prod behind head
# ===========================================================================

class TestBaselineIsDeployedSchema:

    def test_baseline_lacks_phase_78_schema_and_head_has_it(self, tmp_path):
        """The load-bearing property of this phase.

        The deployed database (rev b3aad361) has no phase 7/8 columns; the
        baseline reproduces THAT schema. If the baseline instead carried them,
        `alembic stamp 0001_baseline` on production would report "at head"
        with the columns missing — CDX-006 double-counting, silently.
        """
        url = upgrade_to(tmp_path, BASELINE_REVISION)
        insp = inspect(create_engine(url))
        bot_run_cols = {c["name"] for c in insp.get_columns("bot_runs")}
        trade_cols = {c["name"] for c in insp.get_columns("trades")}
        index_names = {i["name"] for i in insp.get_indexes("trades")}

        assert not (PHASE_78_BOT_RUN_COLUMNS & bot_run_cols)
        assert not (PHASE_78_TRADE_COLUMNS & trade_cols)
        assert DEDUP_INDEX not in index_names

        # ... and 0002 supplies all of it.
        command.upgrade(alembic_config(url), "head")
        insp = inspect(create_engine(url))
        assert PHASE_78_BOT_RUN_COLUMNS <= {c["name"] for c in insp.get_columns("bot_runs")}
        assert PHASE_78_TRADE_COLUMNS <= {c["name"] for c in insp.get_columns("trades")}
        assert DEDUP_INDEX in {i["name"] for i in insp.get_indexes("trades")}

    def test_stamped_production_database_is_behind_head_and_refused(self, tmp_path):
        """The production runbook, end to end.

        A pre-existing database stamped at the baseline must be REFUSED (it is
        behind head), which is what forces `alembic upgrade head` to run and
        actually add the phase 7/8 schema. A baseline containing the phase 7/8
        columns would make this database look up-to-date instead.
        """
        url = upgrade_to(tmp_path, BASELINE_REVISION)
        # Simulate the runbook's stamp on a pre-alembic database: drop the
        # version table, then stamp the baseline.
        engine = create_engine(url)
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE alembic_version"))
        command.stamp(alembic_config(url), BASELINE_REVISION)

        mgr = startup_manager(url)
        with pytest.raises(MigrationStateError) as exc:
            asyncio.get_event_loop_policy().new_event_loop().run_until_complete(
                mgr.verify_schema_at_head()
            )
        assert BASELINE_REVISION in str(exc.value)
        assert "upgrade head" in str(exc.value)

        # And after the upgrade the same startup accepts it.
        command.upgrade(alembic_config(url), "head")
        assert asyncio.get_event_loop_policy().new_event_loop().run_until_complete(
            startup_manager(url).verify_schema_at_head()
        ) == get_head_revision()

    def test_dedup_index_enforced_on_the_migrated_legacy_table(self, tmp_path):
        """0002 must install a dedup index that actually REJECTS a duplicate
        scoped fill on a pre-existing, populated trades table — the money
        guarantee phase 8's ad-hoc CREATE UNIQUE INDEX used to provide."""
        url = upgrade_to(tmp_path, BASELINE_REVISION)
        engine = create_engine(url)
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO orders (id, client_order_id, created_at, updated_at,"
                " account_name, connector_name, trading_pair, trade_type,"
                " order_type, amount, status, filled_amount) "
                "VALUES (1, 'c-1', '2026-01-01', '2026-01-01', 'acct-1', 'nonkyc',"
                " 'XMR-USDT', 'BUY', 'LIMIT', 1, 'OPEN', 0)"
            ))
            # A legacy fill: no scoped identity exists at the baseline.
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid) "
                "VALUES (1, 'legacy-1', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0)"
            ))

        command.upgrade(alembic_config(url), "head")

        with engine.begin() as conn:
            # The legacy row survived, with NULL scoped identity (not fabricated).
            row = conn.execute(text(
                "SELECT account_name, connector_name, exchange_trade_id FROM trades"
                " WHERE trade_id='legacy-1'"
            )).fetchone()
            assert row == (None, None, None)
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid, account_name,"
                " connector_name, exchange_trade_id) "
                "VALUES (1, 'n-1', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                " 'acct-1', 'nonkyc', 'T1')"
            ))
            # Same account+exchange id, DIFFERENT connector: a legitimate
            # distinct fill, must insert (the constraint is the full triple).
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid, account_name,"
                " connector_name, exchange_trade_id) "
                "VALUES (1, 'n-1b', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                " 'acct-1', 'other-dex', 'T1')"
            ))

        # The duplicate scoped triple is REJECTED by the migrated index.
        with pytest.raises(IntegrityError):
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                    " trade_type, amount, price, fee_paid, account_name,"
                    " connector_name, exchange_trade_id) "
                    "VALUES (1, 'n-2', '2026-01-01', 'XMR-USDT', 'BUY', 1, 100, 0,"
                    " 'acct-1', 'nonkyc', 'T1')"
                ))

        # A second id-less fill still inserts (NULLs are distinct).
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO trades (order_id, trade_id, timestamp, trading_pair,"
                " trade_type, amount, price, fee_paid) "
                "VALUES (1, 'legacy-2', '2026-01-02', 'XMR-USDT', 'BUY', 1, 100, 0)"
            ))

    def test_legacy_stopped_row_survives_migration_as_unverified(self, tmp_path):
        """CDX-005 across the migration: a STOPPED row that predates the
        evidence schema must land UNVERIFIED with no fabricated evidence. A
        server_default of 'VERIFIED' in 0002 would bless every legacy stop."""
        url = upgrade_to(tmp_path, BASELINE_REVISION)
        engine = create_engine(url)
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO bot_runs (bot_name, instance_name, deployed_at,"
                " strategy_type, strategy_name, run_status, deployment_status,"
                " account_name, stopped_at) "
                "VALUES ('legacy', 'inst-1', '2026-01-01', 'script', 's', 'STOPPED',"
                " 'DEPLOYED', 'acct-1', '2026-01-01')"
            ))

        command.upgrade(alembic_config(url), "head")

        with engine.begin() as conn:
            row = conn.execute(text(
                "SELECT retirement_status, retirement_evidence FROM bot_runs"
                " WHERE bot_name='legacy'"
            )).fetchone()
        assert row[0] == "UNVERIFIED"
        assert row[1] is None


# ===========================================================================
# 0005: upstream's tables, on a database that has rows
# ===========================================================================

def describe(url: str) -> dict:
    """Every table with its columns, indexes and constraints, as the database reports them."""
    inspector = inspect(create_engine(url))
    return {table: {
        "columns": {c["name"]: (str(c["type"]), c["nullable"], c["default"]) for c in inspector.get_columns(table)},
        "primary_key": inspector.get_pk_constraint(table)["constrained_columns"],
        "indexes": {i["name"]: (i["column_names"], i["unique"]) for i in inspector.get_indexes(table)},
        "unique": {u["name"]: u["column_names"] for u in inspector.get_unique_constraints(table)},
        "foreign_keys": [(k["constrained_columns"], k["referred_table"], k["referred_columns"], k["options"])
                         for k in inspector.get_foreign_keys(table)],
    } for table in inspector.get_table_names() if table != "alembic_version"}


def contents(url: str) -> dict:
    """Every row of every table, as stored."""
    engine = create_engine(url)
    tables = [table for table in inspect(engine).get_table_names() if table != "alembic_version"]
    with engine.connect() as conn:
        return {table: [dict(row) for row in conn.execute(text(f"SELECT * FROM {table}")).mappings()]
                for table in tables}


def insert_row(url: str, table: str) -> None:
    """One row with a value in every column. A text column holds its own name, so that a
    column that refers to another table by name finds its row there."""
    engine = create_engine(url)
    values = {}
    for number, column in enumerate(inspect(engine).get_columns(table), start=1):
        values[column["name"]] = {
            int: 1,
            bool: True,
            str: column["name"],
            Decimal: number + 0.5,
            datetime: f"2026-01-01 00:00:{number:02d}",
        }[column["type"].python_type]
    with engine.begin() as conn:
        conn.execute(text(f"INSERT INTO {table} ({', '.join(values)}) VALUES (:{', :'.join(values)})"), values)


def revision_of(url: str) -> str:
    with create_engine(url).connect() as conn:
        return get_current_revision(conn)


class TestUpstreamTables:

    @pytest.fixture
    def deployed(self, tmp_path):
        """A database at 0004 with a row in every table."""
        url = upgrade_to(tmp_path, DEPLOYED_REVISION)
        for table in SCHEMA_AT_0004:
            insert_row(url, table)
        return url

    def test_the_released_revisions_build_what_they_always_built(self, tmp_path):
        url = upgrade_to(tmp_path, DEPLOYED_REVISION)
        assert {table: set(description["columns"]) for table, description in describe(url).items()} == {
            table: set(columns.split()) for table, columns in SCHEMA_AT_0004.items()}

    def test_the_upgrade_only_adds_and_changes_no_row(self, deployed):
        rows, schema = contents(deployed), describe(deployed)
        assert all(len(found) == 1 for found in rows.values())

        command.upgrade(alembic_config(deployed), UPSTREAM_REVISION)

        # What was refunded for a position from before is unknown, and unknown is not zero.
        rows["gateway_clmm_positions"][0]["position_rent_refunded"] = None
        assert contents(deployed) == {**rows, **{table: [] for table in UPSTREAM_TABLES}}

        upgraded = describe(deployed)
        assert set(upgraded) - set(schema) == UPSTREAM_TABLES
        added = upgraded["gateway_clmm_positions"]["columns"].pop("position_rent_refunded")
        assert added == ("NUMERIC(30, 18)", True, None)
        assert {table: upgraded[table] for table in schema} == schema

    def test_the_same_upgrade_twice_changes_nothing(self, deployed):
        command.upgrade(alembic_config(deployed), "head")
        for table in UPSTREAM_TABLES:
            insert_row(deployed, table)
        before = contents(deployed), describe(deployed)

        command.upgrade(alembic_config(deployed), "head")

        assert (contents(deployed), describe(deployed)) == before
        assert revision_of(deployed) == get_head_revision()

    def test_an_empty_database_at_head_is_the_one_the_models_build(self, tmp_path):
        """Alembic's own comparison above leaves out primary keys, among others."""
        (tmp_path / "models").mkdir()
        from_models = db_url(tmp_path / "models")
        Base.metadata.create_all(create_engine(from_models))
        assert describe(upgrade_to(tmp_path, "head")) == describe(from_models)

    def test_the_statements_for_postgresql_are_those_of_the_models(self):
        """SQLite reports neither a time zone nor a serial id. The statements for the owner's
        kind of database show both, and need no server."""
        output = io.StringIO()
        context = MigrationContext.configure(
            dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output})
        with Operations.context(context):
            ScriptDirectory.from_config(alembic_config()).get_revision(UPSTREAM_REVISION).module.upgrade()
        issued = sorted(" ".join(statement.split()) for statement in output.getvalue().split(";") if statement.strip())

        expected = ["ALTER TABLE gateway_clmm_positions ADD COLUMN position_rent_refunded NUMERIC(30, 18)"]
        for name in UPSTREAM_TABLES:
            table = Base.metadata.tables[name]
            for statement in (CreateTable(table), *map(CreateIndex, table.indexes)):
                expected.append(" ".join(str(statement.compile(dialect=postgresql.dialect())).split()))
        assert issued == sorted(expected)

    def test_every_startup_alter_of_upstream_is_in_a_revision(self, tmp_path):
        """Upgraded one revision at a time, each column appears where the list above says."""
        url = db_url(tmp_path)
        first_seen = {}
        for script in reversed(list(ScriptDirectory.from_config(alembic_config()).walk_revisions())):
            command.upgrade(alembic_config(url), script.revision)
            for table, description in describe(url).items():
                for column in description["columns"]:
                    first_seen.setdefault((table, column), script.revision)
        assert {column: first_seen.get(column) for column in UPSTREAM_STARTUP_ALTERS} == UPSTREAM_STARTUP_ALTERS

    def test_the_downgrade_removes_what_the_revision_added_and_nothing_else(self, deployed):
        before = contents(deployed), describe(deployed)
        command.upgrade(alembic_config(deployed), UPSTREAM_REVISION)

        command.downgrade(alembic_config(deployed), DEPLOYED_REVISION)

        assert (contents(deployed), describe(deployed)) == before
        assert revision_of(deployed) == DEPLOYED_REVISION

    @pytest.mark.parametrize("recorded", [*sorted(UPSTREAM_TABLES), "gateway_clmm_positions.position_rent_refunded"])
    def test_the_downgrade_refuses_while_something_is_recorded(self, tmp_path, recorded):
        url = upgrade_to(tmp_path, UPSTREAM_REVISION)
        insert_row(url, recorded.split(".")[0])
        before = contents(url), describe(url)

        with pytest.raises(RuntimeError, match=rf"recorded in {re.escape(recorded)}\. Nothing was changed"):
            command.downgrade(alembic_config(url), DEPLOYED_REVISION)

        assert (contents(url), describe(url)) == before
        assert revision_of(url) == UPSTREAM_REVISION

    def test_the_downgrade_for_postgresql_locks_the_tables_before_it_looks(self, monkeypatch):
        """A row committed after its table was checked would go with the table. There is no server
        here, so this proves the statements and their order; that the lock makes a writer wait is
        PostgreSQL's part (upgrade/TEST_DISPOSITION.md)."""
        output = io.StringIO()

        class EmptyDatabase:
            """Answers each check with "no row" and writes it down among the other statements."""
            dialect = postgresql.dialect()

            def execute(self, statement):
                output.write(f"{statement};")
                return SimpleNamespace(first=lambda: None)

        context = MigrationContext.configure(
            dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output})
        with Operations.context(context), monkeypatch.context() as patch:
            patch.setattr(op, "get_bind", EmptyDatabase)
            ScriptDirectory.from_config(alembic_config()).get_revision(UPSTREAM_REVISION).module.downgrade()
        issued = [" ".join(statement.split()) for statement in output.getvalue().split(";") if statement.strip()]

        assert [statement.split()[0] for statement in issued] == ["LOCK"] + ["SELECT"] * 5 + ["DROP"] * 4 + ["ALTER"]
        locked = re.fullmatch(r"LOCK TABLE (.+) IN ACCESS EXCLUSIVE MODE", issued[0])
        assert locked, issued[0]
        assert set(locked.group(1).split(", ")) == UPSTREAM_TABLES | {"gateway_clmm_positions"}


# ===========================================================================
# Fatal migration state at startup
# ===========================================================================

class TestStartupSchemaCheck:

    @pytest.mark.asyncio
    @pytest.mark.parametrize("revision, missing", [
        ("0004_purse_harvest_honesty", "0005_upstream_tables"),
        ("0002_evidence_fill_identity", "0003_purse_snapshots, 0004_purse_harvest_honesty, 0005_upstream_tables"),
    ])
    async def test_an_older_revision_is_fatal_and_the_missing_ones_are_named(self, tmp_path, revision, missing):
        """The message has the names and the command that adds them. A stamp is for a database
        without a version table; here it would record a schema that is not there."""
        url = upgrade_to(tmp_path, revision)

        with pytest.raises(MigrationStateError) as exc:
            await startup_manager(url).verify_schema_at_head()

        message = str(exc.value)
        assert f"at alembic revision '{revision}'" in message
        assert f"Missing: {missing}" in message
        assert "alembic -c alembic.ini upgrade head" in message
        assert " stamp " not in message

    @pytest.mark.asyncio
    async def test_the_command_in_the_message_upgrades_the_database_that_was_refused(self, tmp_path):
        """Run as it is printed, from the application root, by somebody whose shell has an
        ALEMBIC_CONFIG for another database."""
        url = upgrade_to(tmp_path, DEPLOYED_REVISION)
        with pytest.raises(MigrationStateError) as exc:
            await startup_manager(url).verify_schema_at_head()
        arguments, = re.findall(r"^ +alembic (.+)$", str(exc.value), re.MULTILINE)

        env = {**os.environ, "DATABASE_URL": url, "ALEMBIC_CONFIG": str(configuration_for_another_database(tmp_path))}
        env.pop("HBOT_DATABASE", None)  # would override DATABASE_URL
        proc = subprocess.run([sys.executable, "-m", "alembic", *arguments.split()],
                              cwd=REPO_ROOT, env=env, capture_output=True, text=True)

        assert proc.returncode == 0, proc.stderr
        assert await startup_manager(url).verify_schema_at_head() == get_head_revision()
        assert not (tmp_path / "other" / "api.db").exists()

    @pytest.mark.asyncio
    async def test_absent_version_table_is_fatal(self, tmp_path):
        """Spec: version table absent -> FATAL, with the runbook commands.

        Mutation this catches: making the check pass when the version table is
        absent (e.g. `if current is None: return head` in
        migration_state.check_schema_at_head) -> no raise -> this fails.
        """
        url = upgrade_to(tmp_path, "head")
        with create_engine(url).begin() as conn:
            conn.execute(text("DROP TABLE alembic_version"))  # a pre-alembic database

        with pytest.raises(MigrationStateError) as exc:
            await startup_manager(url).verify_schema_at_head()

        message = str(exc.value)
        # The error must be actionable: both runbook commands, by name.
        assert f"alembic -c alembic.ini stamp {BASELINE_REVISION}" in message
        assert "alembic -c alembic.ini upgrade head" in message

    @pytest.mark.asyncio
    async def test_database_at_head_passes(self, tmp_path):
        url = upgrade_to(tmp_path, "head")
        assert await startup_manager(url).verify_schema_at_head() == get_head_revision()

    @pytest.mark.asyncio
    async def test_unknown_revision_is_fatal(self, tmp_path):
        """A database stamped with a revision this code does not know (e.g. a
        rollback to an older image) must be refused, not assumed compatible."""
        url = upgrade_to(tmp_path, "head")
        with create_engine(url).begin() as conn:
            conn.execute(text("UPDATE alembic_version SET version_num = 'deadbeef'"))

        with pytest.raises(MigrationStateError) as exc:
            await startup_manager(url).verify_schema_at_head()
        assert "deadbeef" in str(exc.value)

    @pytest.mark.asyncio
    async def test_check_failure_is_fatal_not_ignored(self):
        """Spec: 'check failure -> FATAL'. If the database cannot even be
        asked, the schema state is unknown; the old code logged and served
        anyway. Mutation: swallow the exception and return -> this fails.
        """

        class ExplodingEngine:
            @asynccontextmanager
            async def connect(self):
                raise OSError("connection refused")
                yield  # pragma: no cover

        mgr = AsyncDatabaseManager.__new__(AsyncDatabaseManager)
        mgr.engine = ExplodingEngine()
        with pytest.raises(MigrationStateError) as exc:
            await mgr.verify_schema_at_head()
        assert "connection refused" in str(exc.value)

    def test_check_reports_head_revision_for_a_current_database(self, tmp_path):
        """The check helper itself, on a real connection at head."""
        url = upgrade_to(tmp_path, "head")
        with create_engine(url).connect() as conn:
            assert check_schema_at_head(conn) == get_head_revision()


# ===========================================================================
# The removed machinery stays removed
# ===========================================================================

class TestDeadCodeRemoved:

    def test_dead_hummingbot_table_drops_are_gone(self):
        """CDX-013: `hummingbot_orders` / `hummingbot_trade_fills` /
        `hummingbot_order_status` match no table in either repo — the DROPs
        were no-ops that did not do what they claimed. They must not come back
        (and no startup path may drop tables at all)."""
        assert not hasattr(AsyncDatabaseManager, "_drop_hummingbot_tables")
        for name in ("connection.py", "migration_state.py"):
            source = (REPO_ROOT / "database" / name).read_text(encoding="utf-8")
            assert "hummingbot_orders" not in source
            assert "hummingbot_trade_fills" not in source
            assert "hummingbot_order_status" not in source
            assert "DROP TABLE" not in source.upper()

    def test_startup_no_longer_builds_or_alters_schema(self):
        """create_all and the ad-hoc ALTERs are gone: schema is alembic's job.

        Their failure modes were logged-and-swallowed, which is precisely the
        fail-open CDX-013 reported.
        """
        source = (REPO_ROOT / "database" / "connection.py").read_text(encoding="utf-8")
        assert "create_all" not in source
        assert "ALTER TABLE" not in source.upper()
        assert not hasattr(AsyncDatabaseManager, "create_tables")
        assert not hasattr(AsyncDatabaseManager, "_run_migrations")
        assert not hasattr(AsyncDatabaseManager, "_create_unique_indexes")

    def test_startup_path_calls_the_verification(self):
        """Cheap sanity check: main.py references the verification and no longer
        builds tables. NOT sufficient on its own (a substring survives an
        `if False:` guard) — the real wiring is proven by
        test_lifespan_aborts_when_schema_not_at_head below (CDX-R02)."""
        main_source = (REPO_ROOT / "main.py").read_text(encoding="utf-8")
        assert "verify_schema_at_head()" in main_source
        assert "create_tables()" not in main_source

    @pytest.mark.asyncio
    async def test_lifespan_aborts_when_schema_not_at_head(self, monkeypatch):
        """The REAL FastAPI lifespan must abort startup when the schema check
        fails — not merely mention it (CDX-R02).

        Every startup side effect BEFORE the schema check is neutralised, the
        database manager is made to report a bad schema, and the actual
        `main.lifespan` context is entered. Correct code awaits the check at
        main.py:145 and the MigrationStateError propagates out of startup.

        Mutation this catches: main.py:145 -> `if False: await
        db_manager.verify_schema_at_head()`. The check is then never awaited, no
        MigrationStateError is raised, and this test fails (the older
        substring/helper tests kept passing under exactly that mutation).
        """
        import sys
        from unittest.mock import AsyncMock, MagicMock

        # logfire is an optional runtime dep not installed in this test env, and
        # main.py configures it at import. Stub it so the REAL main module (and
        # its real lifespan) can be imported; everything else in main imports
        # normally here.
        monkeypatch.setitem(sys.modules, "logfire", MagicMock())
        import main

        # Neutralise the pre-check startup side effects (main.py:108-141).
        monkeypatch.setattr(
            main.BackendAPISecurity, "new_password_required", staticmethod(lambda: False)
        )
        monkeypatch.setattr(main, "ETHKeyFileSecretManger", MagicMock())
        # Upstream logs the master account in before the schema check.
        monkeypatch.setattr(main.BackendAPISecurity, "login_account", staticmethod(lambda **kwargs: True))
        monkeypatch.setattr(main.GatewayHttpClient, "get_instance", MagicMock())
        # http gateway URL -> the mTLS cert-sync branch (which imports extra
        # modules) is skipped; the check still runs right after.
        monkeypatch.setattr(main.settings.gateway, "url", "http://localhost:15888")

        # The database reports it is NOT at head.
        failing_manager = MagicMock()
        failing_manager.verify_schema_at_head = AsyncMock(
            side_effect=MigrationStateError("schema behind head")
        )
        monkeypatch.setattr(main, "AsyncDatabaseManager", MagicMock(return_value=failing_manager))

        with pytest.raises(MigrationStateError):
            async with main.lifespan(MagicMock()):
                pytest.fail("startup must abort at the schema check, never reach the body")

        failing_manager.verify_schema_at_head.assert_awaited_once()


# ===========================================================================
# Compatibility with the stacks' migrate service (read-only cross-check)
# ===========================================================================

class TestMigrateServiceCompatibility:

    def test_alembic_ini_is_at_the_invocation_root(self):
        """The stacks' migrate service runs `bash scripts/run-migrations.sh`,
        which `cd`s to the app root and checks `[ -f alembic.ini ]` before doing
        anything. alembic.ini and the alembic/ scaffold must therefore sit at
        the repo root, which is that CWD in the built image.
        """
        assert (REPO_ROOT / "alembic.ini").is_file()
        assert (REPO_ROOT / "alembic" / "env.py").is_file()
        assert (REPO_ROOT / "alembic" / "versions").is_dir()

    def test_runtime_image_packages_the_scaffold(self):
        """The scaffold existing in the CHECKOUT is not enough: neither the
        migrate service nor the API container mounts the repo root — they run
        from the built image. If the Dockerfile does not COPY alembic.ini and
        alembic/ into /hummingbot-api, the migrate service fails and the API's
        startup check has no scaffold to read (CDX-R01).

        Mutation this catches: reverting the Dockerfile copy line to
        `COPY main.py config.py deps.py ./` (dropping alembic.ini) — the
        assertion on alembic.ini being copied then fails.
        """
        dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        copy_lines = [ln.strip() for ln in dockerfile.splitlines()
                      if ln.strip().upper().startswith("COPY")]

        def _copied(token: str) -> bool:
            # A COPY whose source list contains `token` (destination is the last
            # arg, so a bare `alembic` dir or `alembic.ini` on the left side).
            return any(token in ln.split()[1:-1] for ln in copy_lines)

        assert _copied("alembic.ini"), (
            "Dockerfile must COPY alembic.ini into the image; without it the "
            "migrate service fails and the API cannot verify head."
        )
        assert _copied("alembic"), "Dockerfile must COPY the alembic/ directory into the image."

    def test_alembic_is_a_declared_runtime_dependency(self):
        """The API imports alembic at startup (database/migration_state.py) and
        the migrate service invokes the alembic CLI. alembic is not a transitive
        dependency of anything in pyproject.toml, so it must be declared
        explicitly or the rebuilt image would lack it entirely (CDX-R01). The
        image installs with --no-dev, so the dev group does not count."""
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        declared = {re.match(r"[A-Za-z0-9._-]+", dependency).group().lower()
                    for dependency in pyproject["project"]["dependencies"]}
        # asyncpg is the driver the migrate service connects with.
        assert {"alembic", "asyncpg"} <= declared, \
            "pyproject.toml must declare alembic and asyncpg as runtime dependencies."

    def test_env_resolves_target_db_from_settings(self, monkeypatch, tmp_path):
        """The migrate service passes the database ONLY via DATABASE_URL, and
        alembic.ini deliberately holds no URL, so env.py must resolve the URL
        from the app settings (which read DATABASE_URL). This runs the REAL
        resolver: a real `alembic upgrade head` with sqlalchemy.url unset, and
        proves the migration landed on the settings-resolved database (CDX-R03).

        Mutation this catches: alembic/env.py `_database_url` -> `return
        "sqlite:///wrong.db"`. Migrations then go to wrong.db, the target below
        never gets an alembic_version table, and this test fails. (The old test
        only constructed DatabaseSettings() and never executed the resolver, so
        it passed under exactly that mutation.)
        """
        cfg = alembic_config()
        assert cfg.get_main_option("sqlalchemy.url") in (None, "")

        target = f"sqlite:///{(tmp_path / 'from_settings.db').as_posix()}"
        # env.py does `from config import settings; return settings.database.url`
        # — the singleton the real migrate process resolves through. Point it at
        # the target the way DATABASE_URL would in that process.
        import config

        monkeypatch.setattr(config.settings.database, "url", target)

        command.upgrade(cfg, "head")

        # The RESOLVED database received the migration.
        target_tables = set(inspect(create_engine(target)).get_table_names())
        assert "alembic_version" in target_tables
        assert set(Base.metadata.tables) <= target_tables

    def test_database_url_env_var_feeds_settings(self, monkeypatch):
        """The other half of the contract: DatabaseSettings reads DATABASE_URL,
        so a fresh process picks up the migrate service's env var."""
        target = "postgresql+asyncpg://u:p@h:5432/db"
        monkeypatch.setenv("DATABASE_URL", target)
        from config import DatabaseSettings

        assert DatabaseSettings().url == target


# ===========================================================================
# The migrate entrypoint script — scripts/run-migrations.sh (CDX-013 adoption)
# ===========================================================================

MIGRATE_SCRIPT = REPO_ROOT / "scripts" / "run-migrations.sh"


def _resolve_working_bash():
    """Return the FULL path of a bash that can actually execute, or None.

    `shutil.which("bash")` alone is not enough on Windows: it may resolve to the
    WSL launcher (System32\\bash.exe) with no distro behind it, which fails to
    exec. Worse, invoking the bare name "bash" via subprocess uses Windows'
    CreateProcess search (System32 BEFORE PATH), so the guard and the test could
    pick different bashes. Resolving to one full path and using it in BOTH the
    probe and the test call keeps them consistent: the tests run wherever bash
    really works (Linux CI, Git Bash) and skip cleanly where it does not.
    """
    exe = shutil.which("bash")
    if not exe:
        return None
    try:
        proc = subprocess.run([exe, "-c", "echo ok"], capture_output=True,
                              text=True, timeout=15)
    except OSError:
        return None
    return exe if (proc.returncode == 0 and proc.stdout.strip() == "ok") else None


_BASH = _resolve_working_bash()


class TestMigrateScriptWiring:
    """Static cross-checks: the script ships in the image and stays consistent
    with the alembic revisions it drives. These are the mirror-drift tripwires
    for the parts a Linux-only behavioural run cannot assert on every platform.
    """

    def test_script_ships_in_the_image(self):
        """The migrate service runs `bash scripts/run-migrations.sh` from the
        BUILT image (nothing mounts the repo), so the Dockerfile must COPY the
        scripts/ directory. Mutation this catches: deleting `COPY scripts
        ./scripts` — the service would then find nothing to run.
        """
        assert MIGRATE_SCRIPT.is_file()
        dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        copy_lines = [ln.strip() for ln in dockerfile.splitlines()
                      if ln.strip().upper().startswith("COPY")]
        # A COPY whose source list (everything but the destination) names scripts/.
        assert any("scripts" in ln.split()[1:-1] for ln in copy_lines), \
            "Dockerfile must COPY the scripts/ directory into the image."

    def test_script_stamps_the_real_baseline_revision(self):
        """The adopt path stamps a HARDCODED revision. It must be the baseline
        alembic actually knows, or a legacy database gets stamped at a bogus
        revision and the upgrade chain breaks. Mutation this catches: renaming
        0001_baseline in alembic/ without updating the script (or vice versa).
        """
        text = MIGRATE_SCRIPT.read_text(encoding="utf-8")
        assert f'BASELINE_REVISION="{BASELINE_REVISION}"' in text

    def test_script_stamps_only_untracked_existing_schema(self, tmp_path):
        """The safety invariant of the adopt decision, asserted on the probe the
        script runs: it may signal a stamp ONLY when there is no alembic_version
        table AND the schema already exists. Stamping a database alembic already
        tracks, or a fresh empty one, is the bug this guards.
        """
        script = MIGRATE_SCRIPT.read_text(encoding="utf-8")
        assert "python -m database.baseline_adoption" in script

        assert probe(db_url(tmp_path)) is False  # fresh
        url = upgrade_to(tmp_path, BASELINE_REVISION)
        assert probe(url) is False  # tracked
        execute(url, "DROP TABLE alembic_version")
        assert probe(url) is True  # legacy


def execute(url: str, *statements: str) -> None:
    with create_engine(url).begin() as conn:
        for statement in statements:
            conn.execute(text(statement))


def probe(url: str) -> bool:
    with create_engine(url).connect() as conn:
        return needs_baseline_stamp(conn)


def legacy_database(tmp_path: Path) -> str:
    """The deployed schema as the pre-alembic image left it: no version table."""
    url = upgrade_to(tmp_path, BASELINE_REVISION)
    execute(url, "DROP TABLE alembic_version")
    return url


def configuration_for_another_database(tmp_path: Path) -> Path:
    """A complete Alembic configuration that names the database other/api.db."""
    (tmp_path / "other").mkdir()
    path = tmp_path / "other" / "alembic.ini"
    path.write_text(
        (REPO_ROOT / "alembic.ini").read_text(encoding="utf-8")
        .replace("%(here)s", REPO_ROOT.as_posix())
        .replace("sqlalchemy.url =", f"sqlalchemy.url = {db_url(tmp_path / 'other')}"),
        encoding="utf-8")
    return path


class TestBaselineComparison:
    """An untracked database is adopted only when its table and column names are
    those of revision 0001_baseline. Before, one table (account_states) decided."""

    def test_the_expected_names_are_those_of_the_baseline_revision(self, tmp_path):
        inspector = inspect(create_engine(legacy_database(tmp_path)))
        expected = {table: {c["name"] for c in inspector.get_columns(table)}
                    for table in inspector.get_table_names()}
        assert baseline_adoption.baseline_columns() == expected
        assert {"account_states", "orders", "trades", "bot_runs"} <= set(expected)

    def test_a_missing_column_is_refused_by_name(self, tmp_path):
        url = legacy_database(tmp_path)
        execute(url, "ALTER TABLE trades DROP COLUMN fee_currency")
        with pytest.raises(MigrationStateError, match=r"Missing: column trades\.fee_currency\."):
            probe(url)

    @pytest.mark.parametrize("table", ["position_holds", "account_states"])
    def test_a_missing_table_is_refused_by_name(self, tmp_path, table):
        """account_states included: without it the old check took the database for
        an empty one and tried to build the schema over the existing tables."""
        url = legacy_database(tmp_path)
        execute(url, f"DROP TABLE {table}")
        with pytest.raises(MigrationStateError, match=rf"Missing: table {table}\."):
            probe(url)

    def test_everything_that_is_missing_is_named_at_once(self, tmp_path):
        url = legacy_database(tmp_path)
        execute(url, "DROP TABLE gateway_swaps",
                "ALTER TABLE orders DROP COLUMN fee_paid",
                "ALTER TABLE orders DROP COLUMN error_message")
        with pytest.raises(MigrationStateError) as exc:
            probe(url)
        assert "table gateway_swaps, column orders.error_message, column orders.fee_paid" in str(exc.value)

    def test_more_than_the_baseline_is_allowed_and_logged(self, tmp_path, capsys):
        """Other projects of the owner use the same server."""
        url = legacy_database(tmp_path)
        execute(url, "CREATE TABLE other_project (id INTEGER)",
                "ALTER TABLE orders ADD COLUMN other_note TEXT")
        assert probe(url) is True
        output = capsys.readouterr()
        assert "other_project" in output.err
        assert "orders.other_note" in output.err
        assert output.out == ""  # stdout is what the script reads the answer from

    def test_foreign_tables_alone_are_not_a_legacy_schema(self, tmp_path):
        url = db_url(tmp_path)
        execute(url, "CREATE TABLE other_project (id INTEGER)")
        assert probe(url) is False

    @pytest.mark.parametrize("damage", [None, "DROP TABLE position_holds"])
    def test_the_comparison_only_reads(self, tmp_path, damage):
        url = legacy_database(tmp_path)
        if damage:
            execute(url, damage)
        before = (tmp_path / "api.db").read_bytes()
        try:
            probe(url)
        except MigrationStateError:
            assert damage
        assert (tmp_path / "api.db").read_bytes() == before

    def test_the_command_answers_on_stdout_and_refuses_with_an_exit_code(self, tmp_path, monkeypatch, capsys):
        import config

        url = legacy_database(tmp_path)
        # A process of its own reads DATABASE_URL into its settings; here they are loaded already.
        monkeypatch.setattr(config.settings.database, "url", url)
        monkeypatch.delenv("DATABASE_URL", raising=False)
        assert baseline_adoption.main() == 1  # never the default database of the settings
        output = capsys.readouterr()
        assert output.out == ""
        assert "DATABASE_URL is not set" in output.err

        monkeypatch.setenv("DATABASE_URL", url)
        assert baseline_adoption.main() == 0
        assert capsys.readouterr().out == "yes\n"

        execute(url, "DROP TABLE position_holds")
        assert baseline_adoption.main() == 1
        output = capsys.readouterr()
        assert output.out == ""
        assert "table position_holds" in output.err

    def test_the_command_compares_the_database_of_the_file_it_is_given(self, tmp_path, monkeypatch, capsys):
        """The script names one file for the check, the stamp and the upgrade. Were the
        name ignored here, the settings' database (empty: "no") would be compared."""
        import config

        url = legacy_database(tmp_path)
        named = tmp_path / "alembic.ini"
        named.write_text(f"[alembic]\nsqlalchemy.url = {url}\n", encoding="utf-8")
        (tmp_path / "settings").mkdir()
        monkeypatch.setattr(config.settings.database, "url", db_url(tmp_path / "settings"))
        monkeypatch.setenv("DATABASE_URL", db_url(tmp_path / "settings"))

        assert baseline_adoption.main(str(named)) == 0
        assert capsys.readouterr().out == "yes\n"


@pytest.mark.skipif(_BASH is None,
                    reason="a working bash is required to exercise the migrate shell script")
class TestMigrateScriptBehavior:
    """Drive the REAL scripts/run-migrations.sh through every branch with the
    database probe and alembic CLI stubbed, asserting the exact command
    sequence. This is the orchestration the production migrate service performs.
    The tests that use _run_real stub nothing: real probe, real alembic, a real database.
    """

    @staticmethod
    def _write_exec(path: Path, body: str) -> None:
        path.write_text(body, encoding="utf-8", newline="\n")
        path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)

    def _run(self, tmp_path, probe_out="no", probe_fail=False, with_ini=True,
             with_app=True, versions=("0001_baseline.py",)):
        appdir = tmp_path / "app"
        if with_app:
            appdir.mkdir()
            if with_ini:
                (appdir / "alembic.ini").write_text("", encoding="utf-8")
            if versions is not None:
                (appdir / "alembic" / "versions").mkdir(parents=True)
                for name in versions:
                    (appdir / "alembic" / "versions" / name).write_text("", encoding="utf-8")

        bindir = tmp_path / "bin"
        bindir.mkdir()
        calls = tmp_path / "alembic_calls.log"
        # Stub alembic: record each invocation, one per line.
        self._write_exec(bindir / "alembic",
                         '#!/usr/bin/env bash\necho "alembic $*" >> "$ALEMBIC_LOG"\n')
        # Stub python: name the call on stderr, drain stdin, then emit the probe's answer (or fail).
        py = '#!/usr/bin/env bash\necho "python $*" >&2\ncat > /dev/null\n'
        py += 'echo "boom" >&2\nexit 1\n' if probe_fail else f'echo "{probe_out}"\n'
        self._write_exec(bindir / "python", py)

        env = dict(os.environ)
        env["PATH"] = f"{bindir}{os.pathsep}{env['PATH']}"
        env["HBOT_API_DIR"] = str(appdir)          # test seam: point the script at appdir
        env["DATABASE_URL"] = "postgresql+asyncpg://u:p@h:5432/db"
        env["ALEMBIC_LOG"] = str(calls)

        proc = subprocess.run([_BASH, str(MIGRATE_SCRIPT)],
                              env=env, capture_output=True, text=True)
        log = calls.read_text(encoding="utf-8") if calls.exists() else ""
        return proc, [ln for ln in log.splitlines() if ln.strip()]

    def test_legacy_db_is_stamped_then_upgraded(self, tmp_path):
        """Probe says the schema exists but is untracked -> adopt: stamp the
        baseline, THEN upgrade to head. Order matters (a stamp after upgrade is
        meaningless). All three commands are given the same configuration file."""
        proc, calls = self._run(tmp_path, probe_out="yes")
        assert proc.returncode == 0, proc.stderr
        assert "python -m database.baseline_adoption alembic.ini" in proc.stderr.splitlines()
        assert calls == [f"alembic -c alembic.ini stamp {BASELINE_REVISION}", "alembic -c alembic.ini upgrade head"]

    def test_fresh_or_tracked_db_upgrades_without_a_stamp(self, tmp_path):
        """Probe says no adoption needed (empty DB, or already tracked) ->
        plain `upgrade head`, never a stamp."""
        proc, calls = self._run(tmp_path, probe_out="no")
        assert proc.returncode == 0, proc.stderr
        assert calls == ["alembic -c alembic.ini upgrade head"]

    def test_probe_failure_aborts_before_touching_the_database(self, tmp_path):
        """If the state probe fails (DB unreachable / DATABASE_URL wrong), the
        script must exit non-zero and run NO alembic command — never guess a
        branch. Mutation this catches: dropping the `if ! NEED_STAMP=...` guard
        so a failed probe falls through to an unconditional upgrade."""
        proc, calls = self._run(tmp_path, probe_fail=True)
        assert proc.returncode != 0
        assert calls == []

    @pytest.mark.parametrize("broken, named", [
        ({"with_app": False}, "application folder"),
        ({"with_ini": False}, "alembic.ini"),
        ({"versions": None}, "alembic/versions"),
        ({"versions": ()}, "alembic/versions"),
    ])
    def test_absent_scaffold_fails(self, tmp_path, broken, named):
        """A part of the scaffold is missing from the image -> non-zero exit, the
        missing part named, no alembic invocation. It used to exit 0; the API
        then refused to start and nothing said that no migration had run."""
        proc, calls = self._run(tmp_path, **broken)
        assert proc.returncode != 0
        assert named in proc.stderr
        assert calls == []

    def test_unclear_probe_answer_aborts_before_touching_the_database(self, tmp_path):
        """Anything but yes or no is not an answer, and must not count as "no"."""
        proc, calls = self._run(tmp_path, probe_out="something printed on import")
        assert proc.returncode != 0
        assert calls == []

    def _run_real(self, tmp_path, url, **settings_env):
        bindir = tmp_path / "bin"
        bindir.mkdir()
        # tr: python writes \r\n on Windows; in the image there is nothing to remove.
        self._write_exec(bindir / "python",
                         '#!/usr/bin/env bash\nset -o pipefail\n"$REAL_PYTHON" "$@" | tr -d "\\r"\n')
        self._write_exec(bindir / "alembic",
                         '#!/usr/bin/env bash\nexec "$REAL_PYTHON" -m alembic "$@"\n')
        env = dict(os.environ)
        env["PATH"] = f"{bindir}{os.pathsep}{env['PATH']}"
        env["REAL_PYTHON"] = sys.executable
        env["HBOT_API_DIR"] = str(REPO_ROOT)
        env.pop("HBOT_DATABASE", None)  # would override DATABASE_URL
        env["DATABASE_URL"] = url
        env.update(settings_env)
        env["MSYS2_ENV_CONV_EXCL"] = "DATABASE_URL;HBOT_DATABASE"  # Git Bash must not rewrite the URLs
        return subprocess.run([_BASH, str(MIGRATE_SCRIPT)],
                              env=env, capture_output=True, text=True)

    def test_a_legacy_database_ends_at_head(self, tmp_path):
        url = legacy_database(tmp_path)
        proc = self._run_real(tmp_path, url)
        assert proc.returncode == 0, proc.stderr
        with create_engine(url).connect() as conn:
            assert get_current_revision(conn) == get_head_revision()

    def test_a_database_that_is_not_the_baseline_is_left_untouched(self, tmp_path):
        url = legacy_database(tmp_path)
        execute(url, "ALTER TABLE trades DROP COLUMN fee_currency")
        before = (tmp_path / "api.db").read_bytes()
        proc = self._run_real(tmp_path, url)
        assert proc.returncode != 0
        assert "column trades.fee_currency" in proc.stderr
        assert (tmp_path / "api.db").read_bytes() == before

    def test_a_failed_upgrade_ends_with_an_error(self, tmp_path):
        """The API's container is started after this script reported success. A column that is
        there without its revision makes the real upgrade fail."""
        url = upgrade_to(tmp_path, DEPLOYED_REVISION)
        execute(url, "ALTER TABLE gateway_clmm_positions ADD COLUMN position_rent_refunded NUMERIC(30, 18)")
        proc = self._run_real(tmp_path, url)
        assert proc.returncode != 0
        assert "position_rent_refunded" in proc.stderr
        assert "migrations applied" not in proc.stdout
        assert revision_of(url) == DEPLOYED_REVISION

    @pytest.mark.parametrize("named_by_settings", ["empty", "legacy"])
    def test_the_database_that_is_compared_is_the_one_that_is_stamped(self, tmp_path, named_by_settings):
        """HBOT_DATABASE overrides DATABASE_URL in the application's settings, and alembic
        goes where the settings point. A comparison that looked at DATABASE_URL would answer
        for another database: "yes" would stamp an empty one, "no" would build the schema
        over a legacy one."""
        urls = {}
        for name in ("empty", "legacy"):
            (tmp_path / name).mkdir()
        urls["empty"] = db_url(tmp_path / "empty")
        urls["legacy"] = legacy_database(tmp_path / "legacy")
        target = urls.pop(named_by_settings)
        (other_name, other), = urls.items()
        other_file = tmp_path / other_name / "api.db"
        before = other_file.read_bytes() if other_file.exists() else None

        proc = self._run_real(tmp_path, other, HBOT_DATABASE=json.dumps({"url": target}))

        assert proc.returncode == 0, proc.stderr
        assert ("stamping" in proc.stdout) is (named_by_settings == "legacy")
        with create_engine(target).connect() as conn:
            assert get_current_revision(conn) == get_head_revision()
        assert (other_file.read_bytes() if other_file.exists() else None) == before

    def test_an_inherited_alembic_config_does_not_send_the_change_elsewhere(self, tmp_path):
        """ALEMBIC_CONFIG names a complete configuration for another database, and alembic
        follows it when it is given no file. The legacy database that was checked is the
        one that has to be stamped and upgraded; the other one is never opened."""
        url = legacy_database(tmp_path)
        inherited = configuration_for_another_database(tmp_path)

        proc =self._run_real(tmp_path, url, ALEMBIC_CONFIG=str(inherited))

        assert proc.returncode == 0, proc.stderr
        assert "stamping" in proc.stdout
        with create_engine(url).connect() as conn:
            assert get_current_revision(conn) == get_head_revision()
        assert not (tmp_path / "other" / "api.db").exists()


# ===========================================================================
# Online-migration engine routing (sync vs async, by dialect) — CDX-R05
# ===========================================================================

class TestOnlineMigrationRouting:

    def test_is_async_url_classifies_drivers_by_dialect(self):
        from database.migration_runner import is_async_url

        assert is_async_url("postgresql+asyncpg://u:p@h:5432/db") is True
        assert is_async_url("sqlite:///x.db") is False
        assert is_async_url("postgresql+psycopg2://u:p@h:5432/db") is False

    def test_async_url_routes_to_async_runner_never_sync_engine(self):
        """Production runs against postgresql+asyncpg. That URL MUST take the
        async runner; building the synchronous engine for it fails before any
        migration is applied (CDX-R05).

        Mutation this catches: disabling the async branch in
        migration_runner.run_online_migrations (equivalently env.py's old
        `if _is_async_url(url):` -> `if False and ...`) routes the async URL
        into sync_engine_factory, tripping the assertion below.
        """
        from database.migration_runner import run_online_migrations

        calls = {"async": 0}

        def sync_factory_must_not_run(*args, **kwargs):
            raise AssertionError("sync engine must never be built for an async URL")

        def async_runner(url, do_run):
            calls["async"] += 1

        run_online_migrations(
            "postgresql+asyncpg://u:p@h:5432/db",
            do_run_migrations=lambda conn: None,
            sync_engine_factory=sync_factory_must_not_run,
            async_runner=async_runner,
        )
        assert calls["async"] == 1

    def test_sync_url_routes_to_sync_engine_never_async_runner(self, tmp_path):
        """The mirror: a sqlite (sync) URL takes the synchronous engine and
        never the async runner."""
        from database.migration_runner import run_online_migrations

        ran = {"do_run": 0}

        def async_runner_must_not_run(url, do_run):
            raise AssertionError("async runner must never fire for a sync URL")

        def do_run(conn):
            ran["do_run"] += 1

        url = f"sqlite:///{(tmp_path / 'sync.db').as_posix()}"
        run_online_migrations(
            url, do_run_migrations=do_run, async_runner=async_runner_must_not_run
        )
        assert ran["do_run"] == 1
