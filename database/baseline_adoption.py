"""May an untracked database be adopted at the baseline revision?

``scripts/run-migrations.sh`` runs this module before it touches the database:

    python -m database.baseline_adoption alembic.ini

The argument is the Alembic configuration file that the stamp and the upgrade are given
as well; without it the repository's own is used. It prints ``yes`` (stamp the baseline, then upgrade) or ``no`` (upgrade only) on
stdout and everything meant for a reader on stderr. It exits non-zero, with no
answer, when the database holds part of the API's schema but not all of it.

The expected names are not written down a second time: revision 0001_baseline is
executed against an in-memory SQLite database and its tables and columns are read
back. The target database is only ever read.
"""
import os
import sys
from typing import Dict, Set

from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, inspect

from database.migration_runner import run_online_migrations
from database.migration_state import (
    ALEMBIC_INI_PATH,
    BASELINE_REVISION,
    MigrationStateError,
    alembic_config,
    resolve_database_url,
)

VERSION_TABLE = "alembic_version"


def _log(message: str) -> None:
    # stdout carries the answer and nothing else.
    print(f"[migrate] {message}", file=sys.stderr)


def baseline_columns() -> Dict[str, Set[str]]:
    """The column names of every table that revision 0001_baseline creates."""
    revision = ScriptDirectory.from_config(alembic_config()).get_revision(BASELINE_REVISION)
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            with Operations.context(MigrationContext.configure(connection)):
                revision.module.upgrade()
            inspector = inspect(connection)
            return {
                table: {column["name"] for column in inspector.get_columns(table)}
                for table in inspector.get_table_names()
            }
    finally:
        engine.dispose()


def needs_baseline_stamp(connection) -> bool:
    """Decide whether this database has to be stamped before it is upgraded.

    False for a database alembic already tracks and for one that holds none of the
    baseline's tables. True for an untracked database that has every table and every
    column of the baseline. Anything in between raises MigrationStateError naming
    what is missing: stamping it would record a schema it does not have.

    Tables and columns beyond the baseline are allowed, because other projects use
    the same server; they are named in the log.
    """
    inspector = inspect(connection)
    present = set(inspector.get_table_names())
    if VERSION_TABLE in present:
        return False

    baseline = baseline_columns()
    if not present & set(baseline):
        return False

    missing = []
    extra_columns = []
    for table, expected in sorted(baseline.items()):
        if table not in present:
            missing.append(f"table {table}")
            continue
        actual = {column["name"] for column in inspector.get_columns(table)}
        missing.extend(f"column {table}.{name}" for name in sorted(expected - actual))
        extra_columns.extend(f"{table}.{name}" for name in sorted(actual - expected))

    extra_tables = sorted(present - set(baseline))
    if extra_tables:
        _log(f"tables that are not part of {BASELINE_REVISION}, left alone: {', '.join(extra_tables)}")
    if extra_columns:
        _log(f"columns that are not part of {BASELINE_REVISION}, left alone: {', '.join(extra_columns)}")

    if missing:
        raise MigrationStateError(
            f"This database has no {VERSION_TABLE} table and does not match {BASELINE_REVISION}. "
            f"Missing: {', '.join(missing)}. It was not stamped and nothing was changed."
        )
    return True


def main(config_file: str = str(ALEMBIC_INI_PATH)) -> int:
    if not os.environ.get("DATABASE_URL"):
        # The settings would fall back to a default database, which nobody asked to migrate.
        _log("ERROR: DATABASE_URL is not set.")
        return 1

    answers = []
    try:
        # Not DATABASE_URL itself: the settings can override it, and alembic stamps and
        # upgrades the database that the settings name.
        run_online_migrations(
            resolve_database_url(Config(config_file)),
            lambda connection: answers.append(needs_baseline_stamp(connection)),
        )
    except MigrationStateError as error:
        _log(f"ERROR: {error}")
        return 1
    print("yes" if answers[0] else "no")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
