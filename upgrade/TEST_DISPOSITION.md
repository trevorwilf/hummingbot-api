# Tests that fail on the staged merge of the API, and who clears them

Measured twice on commit 15c9c3c with the owner's upgraded engine: 2,189 tests, the same 80 failures both times. 13 of them
are in `tests/test_nonkyc_live_api.py`, which needs the exchange; the gate leaves that file out by path. The other 67 are in
`test/upgrade_quarantine.txt`. 9 fail on upstream alone, 10 on the fork alone, 48 only after the merge.

| Tests | Count | Cause | Phase |
|---|---|---|---|
| test_retirement_fsm (15), test_purse_harvest_honesty (2), test_purse_readmodel ordering (2) | 19 | the fork's tests still pass `container_name`; upstream uses one name for bot and container | API-2.1 |
| test_stop_and_archive_bot_name (2), test_stop_and_archive_failure_paths (3) | 5 | upstream's stand-ins lack the fork's evidence methods | API-2.1 |
| test_deploy_controllers_path_traversal (6), test_docker_service (2) | 8 | the deploy call is a coroutine in the fork and the tests do not await it; one finds the words network_mode="host" in an upstream comment | API-2.2 |
| test_migrations: schema (2), settings (1), start-up (1), dependency (1) | 5 | no Alembic revision for upstream's new tables yet; environment.yml is gone | API-1.1, API-1.2 |
| test_migration_failure_aborts_startup (4), test_position_models_match_their_tables (1) | 5 | upstream tests its run-time migrations, which the fork replaced by Alembic | API-1.2 |
| test_purse_readmodel endpoints (4), test_health_endpoint (1) | 5 | newer FastAPI: "first argument must be string or compiled pattern", included routers have no path. **Check whether the purse endpoints are really broken or only the test application** | API-2.3 |
| test_config (1), test_cors_settings (1), test_env_template_matches_config (2) | 4 | settings prefix and CORS defaults of fork and upstream differ | API-2.3 |
| test_trading_pair_split (1) | 1 | a line of the fork splits a trading pair with a bare split | API-1.3 |
| test_nonkyc_connector_unit (2), test_phase3_hardening (1), test_unified_connector_service (3) | 6 | old fork tests that no longer match the engine; they fail on the fork alone too | API-1.1 |
| test_backtest_candle_cache (1), test_backtest_offloading (2), test_gateway_lp_executor (3), test_system_info (2), test_ticker_sources (1) | 9 | also fail on upstream alone on this PC (processes and timing on Windows, a Gateway service that is not there); to be run in the Linux image | rehearsal |

| Phase | Entries |
|---|---|
| API-1.1 Packaging and collection | 7 |
| API-1.2 Database schema | 9 |
| API-1.3 Fills and order states | 1 |
| API-2.1 Retirement identity | 24 |
| API-2.2 Docker service | 8 |
| API-2.3 Application module and login policy | 5 |
| Rehearsal on Linux (fail on upstream alone on Windows) | 9 |
| **All** | **63** |

The first measurement had 67. 4 of them failed only because `tests/test_auth.py` loaded the application for the first time under
replaced settings; it now loads it before that.

The nine tests of the last group depend on process control, timing or a Gateway service. They stay in the list until the
rehearsal in the Linux image has run them.

## Known weaknesses, written down and not fixed

- The API calls the connector's order status update but never its trade recovery, so a fill that the user stream missed is not
  recovered for an order that the API placed itself. The bots are not affected; they run the whole polling loop.
