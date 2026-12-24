#!/usr/bin/env bash
#
# run-migrations.sh -- database migration entrypoint for the hummingbot-api-migrate
# init container. It ships INSIDE the image (Dockerfile: COPY scripts ./scripts) so it is
# versioned with the alembic revisions it drives and is identical across every stack (VPN
# and no-VPN both just call `bash scripts/run-migrations.sh`).
#
# It handles all three database states safely and idempotently:
#
#   * fresh    (none of the API's tables)      -> `alembic upgrade head` builds the whole schema.
#   * legacy   (deployed before this release: -> `alembic stamp 0001_baseline` adopts the
#               tables exist, no alembic_version)   existing schema, THEN `alembic upgrade head`
#                                                   applies every later revision.
#   * migrated (alembic_version already set)   -> `alembic upgrade head` applies what is missing.
#
# The stamp branch is self-disabling: once a legacy DB is adopted, alembic_version exists, so
# every later run takes the plain upgrade path. A stamp NEVER runs against a DB alembic already
# tracks, and never against a fresh empty DB -- only against a pre-existing, untracked schema
# whose table and column names match revision 0001_baseline. database/baseline_adoption.py makes
# that comparison; it only reads, and it refuses a database that lacks a table or a column.
#
# Every state this script cannot handle ends with a non-zero exit code. Ending with success
# without having migrated leaves an API that refuses to start and nothing that says why.
set -euo pipefail

# The baseline revision a legacy (pre-release) database is stamped at before the delta applies.
# Must match alembic/versions/0001_baseline_*.py. Kept next to that file, in the same image.
BASELINE_REVISION="0001_baseline"

# The Alembic configuration file, relative to the application folder. The check, the stamp and
# the upgrade are all given it by name: without a name alembic takes the file an inherited
# ALEMBIC_CONFIG points to, and could change another database than the one that was checked.
ALEMBIC_INI="alembic.ini"

log() { echo "[migrate] $*"; }
fail() { log "ERROR: $*" >&2; exit 1; }

# App dir. HBOT_API_DIR is an optional override used only by the test harness; production
# leaves it unset and falls back to the image's install path.
if [ -n "${HBOT_API_DIR:-}" ]; then
  cd "$HBOT_API_DIR" || fail "application folder '$HBOT_API_DIR' not found. Nothing was migrated."
else
  cd /hummingbot-api 2>/dev/null || cd /app 2>/dev/null \
    || fail "application folder not found (/hummingbot-api or /app). Nothing was migrated."
fi

[ -f "$ALEMBIC_INI" ] || fail "$ALEMBIC_INI is missing in $PWD. Nothing was migrated."
compgen -G "alembic/versions/*.py" > /dev/null \
  || fail "alembic/versions in $PWD is missing or holds no revision. Nothing was migrated."

log "alembic.ini and revisions found -- detecting database state..."

# python, alembic and asyncpg come from the image's venv, which the Dockerfile puts on PATH.
# Prints exactly "yes" or "no"; its messages go to stderr.
if ! NEED_STAMP="$(python -m database.baseline_adoption "$ALEMBIC_INI" < /dev/null)"; then
  fail "database state check failed; see the message above. Is the database reachable and DATABASE_URL set correctly?"
fi

case "$NEED_STAMP" in
  yes)
    log "pre-existing schema without alembic_version -- stamping $BASELINE_REVISION for one-time adoption."
    alembic -c "$ALEMBIC_INI" stamp "$BASELINE_REVISION"
    ;;
  no) ;;
  *) fail "database state check gave no clear answer. Nothing was migrated." ;;
esac

log "running: alembic -c $ALEMBIC_INI upgrade head"
alembic -c "$ALEMBIC_INI" upgrade head
log "Alembic migrations applied."
