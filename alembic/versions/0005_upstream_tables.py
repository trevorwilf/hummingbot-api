"""upstream's tables: AMM positions and events, executor snapshots, idempotency keys

Revision ID: 0005_upstream_tables
Revises: 0004_purse_harvest_honesty
Create Date: 2026-12-24

Upstream builds these with ``create_all`` and a list of ALTER statements at every
start. Here the schema changes only through a revision, so this one carries what the
merge of upstream 0894adb added to ``database/models.py``: four tables and the column
``gateway_clmm_positions.position_rent_refunded``.

It only adds. No existing row is rewritten: the new column is nullable and has no
default, so a position that was closed before this revision has an unknown refund and
not a refund of zero.

The downgrade removes what this revision added and nothing else. It refuses while one
of the new tables has a row, or while a refund is recorded in the new column. On
PostgreSQL it locks the tables before it looks, so no row can be written between the
check and the removal.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "0005_upstream_tables"
down_revision: Union[str, None] = "0004_purse_harvest_honesty"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLES = (
    "gateway_amm_positions",
    "gateway_amm_events",
    "executor_performance_snapshots",
    "request_idempotency",
)


def _create_indexes(table: str, *columns: str, unique: bool = False) -> None:
    """One index per column, with the name that index=True has in the models."""
    for column in columns:
        op.create_index(op.f(f"ix_{table}_{column}"), table, [column], unique=unique)


def upgrade() -> None:
    op.add_column(
        "gateway_clmm_positions",
        sa.Column("position_rent_refunded", sa.Numeric(precision=30, scale=18), nullable=True),
    )

    op.create_table(
        "gateway_amm_positions",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("position_address", sa.String(), nullable=False),
        sa.Column("pool_address", sa.String(), nullable=False),
        sa.Column("network", sa.String(), nullable=False),
        sa.Column("connector", sa.String(), nullable=False),
        sa.Column("wallet_address", sa.String(), nullable=False),
        sa.Column("base_token", sa.String(), nullable=False),
        sa.Column("quote_token", sa.String(), nullable=False),
        sa.Column("trading_pair", sa.String(), nullable=False),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("closed_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("initial_base_token_amount", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("initial_quote_token_amount", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("base_token_amount", sa.Numeric(precision=30, scale=18), nullable=False),
        sa.Column("quote_token_amount", sa.Numeric(precision=30, scale=18), nullable=False),
        sa.Column("lp_token_amount", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("position_rent", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("position_rent_refunded", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("entry_price", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("current_price", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("last_updated", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    _create_indexes("gateway_amm_positions", "position_address", unique=True)
    _create_indexes(
        "gateway_amm_positions",
        "id", "pool_address", "network", "connector", "wallet_address", "base_token", "quote_token",
        "trading_pair", "created_at", "closed_at", "status",
    )

    op.create_table(
        "gateway_amm_events",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("transaction_hash", sa.String(), nullable=False),
        sa.Column("timestamp", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("connector", sa.String(), nullable=False),
        sa.Column("network", sa.String(), nullable=False),
        sa.Column("wallet_address", sa.String(), nullable=False),
        sa.Column("pool_address", sa.String(), nullable=False),
        sa.Column("position_address", sa.String(), nullable=True),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("base_token_amount", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("quote_token_amount", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("price", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("gas_fee", sa.Numeric(precision=30, scale=18), nullable=True),
        sa.Column("gas_token", sa.String(), nullable=True),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    _create_indexes(
        "gateway_amm_events",
        "id", "transaction_hash", "timestamp", "connector", "network", "wallet_address", "pool_address",
        "position_address", "event_type", "status",
    )

    op.create_table(
        "executor_performance_snapshots",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("timestamp", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("executor_id", sa.String(), nullable=False),
        sa.Column("executor_type", sa.String(), nullable=False),
        sa.Column("account_name", sa.String(), nullable=False),
        sa.Column("connector_name", sa.String(), nullable=False),
        sa.Column("trading_pair", sa.String(), nullable=False),
        sa.Column("controller_id", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("close_type", sa.String(), nullable=True),
        sa.Column("is_terminal", sa.Boolean(), nullable=False),
        sa.Column("net_pnl_quote", sa.Numeric(precision=30, scale=18), nullable=False),
        sa.Column("net_pnl_pct", sa.Numeric(precision=10, scale=6), nullable=False),
        sa.Column("cum_fees_quote", sa.Numeric(precision=30, scale=18), nullable=False),
        sa.Column("filled_amount_quote", sa.Numeric(precision=30, scale=18), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    _create_indexes(
        "executor_performance_snapshots",
        "id", "timestamp", "executor_id", "executor_type", "account_name", "controller_id", "is_terminal",
    )
    op.create_index(
        "ix_exec_perf_executor_timestamp",
        "executor_performance_snapshots",
        ["executor_id", "timestamp"],
        unique=False,
    )

    op.create_table(
        "request_idempotency",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        sa.Column("route", sa.String(), nullable=False),
        sa.Column("request_hash", sa.String(), nullable=False),
        sa.Column("response_status", sa.Integer(), nullable=True),
        sa.Column("response_body", sa.Text(), nullable=True),
        sa.Column("state", sa.String(), nullable=False),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("completed_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    # The arbiter between two requests with the same key: the claim is an INSERT that
    # does nothing on a conflict with this index.
    _create_indexes("request_idempotency", "idempotency_key", unique=True)
    _create_indexes("request_idempotency", "id", "state", "created_at")


def downgrade() -> None:
    connection = op.get_bind()
    if connection.dialect.name == "postgresql":
        # Held until the transaction of the downgrade ends. A write that is under way finishes
        # first and is seen below. A later one waits; it fails when the table is gone, and goes
        # on when the downgrade refuses. SQLite has no such statement.
        op.execute(f"LOCK TABLE {', '.join(_TABLES)}, gateway_clmm_positions IN ACCESS EXCLUSIVE MODE")
    recorded = [table for table in _TABLES if connection.execute(sa.text(f"SELECT 1 FROM {table} LIMIT 1")).first()]
    if connection.execute(
        sa.text("SELECT 1 FROM gateway_clmm_positions WHERE position_rent_refunded IS NOT NULL LIMIT 1")
    ).first():
        recorded.append("gateway_clmm_positions.position_rent_refunded")
    if recorded:
        raise RuntimeError(
            f"Refusing to downgrade {revision}: it would delete what is recorded in {', '.join(recorded)}. "
            "Nothing was changed."
        )

    # The indexes go with their tables.
    for table in reversed(_TABLES):
        op.drop_table(table)
    op.drop_column("gateway_clmm_positions", "position_rent_refunded")
