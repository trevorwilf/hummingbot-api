# Tests that fail on the staged merge of the API, and who clears them

Measured twice on commit 15c9c3c with the owner's upgraded engine: 2,189 tests, the same 80 failures both times. 13 of them
are in `tests/test_nonkyc_live_api.py`, which needs the exchange; the gate leaves that file out by path. The other 67 are in
`test/upgrade_quarantine.txt`. 9 fail on upstream alone, 10 on the fork alone, 48 only after the merge.

| Tests | Count | Cause | Phase |
|---|---|---|---|
| test_packaging: lock file (1) | 1 | added by API-1.1: `uv.lock` names the engine from PyPI, which has no NonKYC connector, and does not contain `alembic`, which `pyproject.toml` declares. The image installs with `uv sync --locked`, which refuses such a file, so **no image can be built until it is regenerated** | the operator runs `scripts/set_engine.sh` (API-3.4) when the engine's package exists, and removes the entry |
| test_backtest_candle_cache (1), test_backtest_offloading (2), test_gateway_lp_executor (3), test_system_info (2), test_ticker_sources (1) | 9 | also fail on upstream alone on this PC (processes and timing on Windows, a Gateway service that is not there); to be run in the Linux image | rehearsal |

| Phase | Entries |
|---|---|
| The operator (lock file) | 1 |
| Rehearsal on Linux (fail on upstream alone on Windows) | 9 |
| **All** | **10** |

The first measurement had 67. 4 of them failed only because `tests/test_auth.py` loaded the application for the first time under
replaced settings; it now loads it before that.

API-1.1 cleared its 7 entries and added the lock file test:

- `test_alembic_is_a_declared_runtime_dependency` reads `pyproject.toml` instead of `environment.yml`.
- The two `NonkycAuth` tests pass a `time_provider` and sign through `rest_authenticate`, the call the engine uses; they compare
  the signature with the exchange's rule. The tests of that file no longer skip when the connector is missing.
- The four status polling tests demanded the connector's own `_status_polling_task`, which neither parent starts. They now
  demand the connector's five tasks, that a leftover status task is stopped, and that the API's own loops run.
- `tests/test_unified_connector_service.py` also runs the application's own start-up (`main.lifespan`) over the real connector and
  accounts services, and polls the orders on a core whose Gateway connector cannot be imported.
- Not in the list, but changed with the rule: `test_absent_scaffold_skips_cleanly` is now `test_absent_scaffold_fails`, and the
  test that `REQUIRED_CORE_SURFACE` is empty now checks its contents.

API-1.1b changes no entry. It reduced `REQUIRED_CORE_SURFACE` to the NonKYC connector and five fields, and removed the test
cases of the names that left the list, with the test of the constructor inspection that was only needed for them.

API-1.2 cleared its 9 entries with revision `0005_upstream_tables`:

- Three of `test_migrations` (the two of the schema and the one of the settings) failed because no revision had upstream's
  tables. They pass unchanged.
- `test_lifespan_aborts_when_schema_not_at_head` had another cause: upstream logs the master account in before the schema check,
  and the test had no stand-in for the login. It has one now.
- `test_migration_failure_aborts_startup.py` keeps the names of its tests and runs the real revisions. One rule of upstream no
  longer holds: a duplicate column was the normal second start and was ignored. Alembic decides by revision, so a repeated upgrade
  issues no statement, and a column that is there without its revision is a failure. Both are tested.
- `test_every_model_column_addition_has_a_migration` looks up every column of every model in a database that the revisions built.

API-1.3 cleared its one entry. `test_no_bare_two_way_unpack_survives_in_the_service` accepts one line by file and text: the copy of
the engine's split in `services/ledger_envelope_contract.py`. The helper cannot take its place, because it reads `DOGE-1-SOL`, which
the engine refuses, and refuses `SOL-`, which the engine reads. Two new tests compare the copy and the helper with the installed
engine. The docstring of that function quoted the line and was reworded, so that the search finds it once.

API-2.1 cleared its 24 entries. Every test keeps its name:

- The 19 tests of the fork (`test_retirement_fsm`, `test_purse_harvest_honesty`, `test_purse_readmodel`) failed on two arguments
  that no longer exist. The shared helper `run_fsm` passes the one name, the stand-in for Docker answers for a container of
  that name, and the tests give it the instance folder that such a container has mounted, so that the real name resolution runs
  in each of them. Their assertions are unchanged.
- The two tests of `test_stop_and_archive_bot_name.py` have stand-ins for the fork's MQTT replies, order check and evidence. They
  look at the MQTT commands where they looked at `stop_bot`, and at the final write of the retirement where they looked at
  `mark_bot_run_stopped`, which the retirement no longer calls.
- The three tests of `test_stop_and_archive_failure_paths.py` described a rule that no longer holds: a run whose stop could not be
  sent, or whose container did not stop, was closed as ERROR. A run now says STOPPED or ERROR only when its container was seen to
  exit. The tests demand that the status stays, that the evidence names the failure, and that the bot stays in the active list.
  The fourth test of that file, which was not in the list, demanded that the bot leaves the active list; it now demands the opposite.
- `mark_bot_run_errored` stays in the orchestrator without a caller, and `update_bot_run_archived` in the repository: the
  retirement writes the run status, the deployment status and the evidence in one transaction.

API-2.2 cleared its 8 entries:

- The tests of `test_deploy_controllers_path_traversal.py` await the deployment. Upstream's rule no longer holds: an unsafe entry was
  skipped with a warning. It now refuses the deployment, and the tests demand that the script config is the only file that was opened.
  `test_a_non_string_controller_entry_is_skipped` passed only because nothing was awaited; it is now `..._is_refused`.
  `test_well_formed_controller_entries_are_still_copied` had an unsafe entry in its list; it now deploys two good ones.
- `test_create_instance_uses_dynamic_network_mode` awaits the deployment and gives it a real request and folder tree.
- `test_no_hardcoded_network_mode_host` passes unchanged with the corrected comment.
- Not in the list, but changed with the rule: `test_missing_source_is_warned_and_skipped` of `test_copyforward_controller_flag.py` is
  now `test_missing_source_is_refused_and_nothing_is_staged`.
- The tests of a link out of the controllers folder make a real one. Where Windows does not allow a symbolic link to a file, they
  use a junction to its folder, so they never skip.

API-2.3 cleared its 5 entries:

- `test_health_endpoint_exists` finds the route with the walk of `tests/route_walk.py`, which looks into included routers.
- `test_explicit_env_vars_still_work` sets `HBOT_API_USERNAME`, `HBOT_API_PASSWORD` and `HBOT_API_CONFIG_PASSWORD`, the names of the
  owner's stack. A new test demands that upstream's names without the prefix count for nothing.
- `test_default_allows_localhost_origins` described upstream's rule, any port of this machine. It demands the four origins of the
  Dashboard and the log viewer, and that other ports are refused.
- The two tests of the template pass with the corrected `setup.sh`. It wrote the login under names that `config.py` does not read, so
  an API set up with it would have run with the default passwords. `doctor.sh` read the same names and is corrected with it.
- Not in the list, but changed with the rule: `test_health_no_auth_required` is now `test_health_requires_the_login`, and
  `test_health_returns_components` logs in.
- `test_cors_not_wildcard` looked at the import of the CORS middleware and could not fail. It looks at its registration, and
  `tests/test_cors_of_the_application.py` asks the application itself.
- `conftest.py` in the root gives the tests of both folders a throwaway login before the application is imported, and keeps the
  settings of the machine and a `.env` file out of it. The tests of the login, `test_websocket_auth_channels.py` among them, log in
  with it. They used the login that the machine has configured.
- `tests/test_doctor.py` runs `doctor.sh` and needs a working bash, like the tests of the migration script. Docker, curl and the
  commands that look at the ports, processes and network of the machine are stand-ins: shell functions, which bash takes before any
  program, checked by the same shell before it runs the script.
- The four purse endpoints of `test_purse_readmodel` were never broken. They failed with the application that `tests/test_auth.py` had
  loaded under replaced settings (above).

API-3.1 changes no entry. A bot starts only in the network of the VPN container and only from the image of the setting. Tests that
changed with the rule:

- `test_get_bot_network_mode_default` demanded `host` when the setting is missing. It demands the refusal.
- `test_create_instance_uses_dynamic_network_mode` demands the id of the VPN container, where it demanded the text of the setting.
- The bot is created and then started, because `containers.run` of the Docker library pulls an image that is not there. The tests that
  deploy (`test_copyforward_*`, `test_docker_service_deploy`, one of `test_retirement_fsm`) therefore look at `containers.create`
  where they looked at `containers.run`. `tests/docker_stand_in.py` gives them a VPN container that runs; its `containers.run` fails,
  and a new bot shows its network only when it is read back after its start, so each deployment that succeeds has done both.
- The golden arguments of `test_copyforward_e2e` changed in two places: the network, which was `host`, and `no-new-privileges`.
- `test_deploy_controllers_path_traversal` had no Docker client at all. It has one that knows the VPN container.
- `test_a_start_that_works_reports_it` starts a bot that was created in the network of the VPN container.
- The container in `test_a_failed_call_to_docker_leaves_the_run_unverified` has the name of its bot, because a removal asks for it.
- `conftest.py` in the root sets throwaway values for `DOCKER_BOT_NETWORK_MODE` and `DOCKER_BOT_IMAGE`, and keeps those of the machine out.
- New: `tests/test_bot_behind_the_vpn.py`, and in `test_copyforward_controller_flag` what a deployment after a refused bot does.

API-3.4 changes no entry; the lock file test waits for the operator. New: `tests/test_engine_image.py`. It runs `scripts/set_engine.sh`
and `scripts/build_image.sh` with stand-ins for Docker and uv on the search path, and `scripts/check_engine.py` with the engine that
the tests run on. It needs a working bash, like the tests of the migration script.

API-3.2 changes no entry. A stop is only verified when the engine's own record says that it is complete, the exchange shows no open order
of the bot, and the archive was read back. New: `tests/test_proven_stop.py`, and `tests/test_stop_record_contract.py`, which compares the
names that this API reads (from `upgrade/ENGINE_REFERENCE.md`) with the engine that is installed. The start-up test of
`tests/test_unified_connector_service.py` also demands that the retirement gets the API's connectors. Tests that changed with the rule:

- The bot of `test_retirement_fsm` (`StubMQTT`) sends the stop record of the present engine after the stop and shows a running strategy
  before it. The text alone, which it sent before, is now the case of the old build. The status is asked for once more, before the stop.
- The retirement asks the exchange and no longer counts rows of the API's order table. The tests that seeded orders for it have a
  stand-in for the connector, and an instance folder with a controller that names the pair: `test_retirement_fsm`,
  `test_purse_readmodel` (`TestHarvestOrdering`), `test_stop_and_archive_bot_name`, and
  `test_retirement_does_not_confirm_while_an_order_waits_for_cancellation` in `test_fill_accounting`.
- `test_no_order_history_fails_closed` is now `test_an_account_without_a_connector_fails_closed`: without a connector there is nobody to ask.
- A stop with `skip_order_cancellation` could be verified and no longer can: `test_cancellation_marker_required_unless_skipped`, and
  `test_skip_order_cancellation_is_recorded_and_never_verified`, which said `..._and_independently_verifiable`. The route's default is
  now false; `test_the_route_retires_the_bot_that_its_answer_names` leaves the argument out.
- The instance folders of `test_retirement_fsm`, `test_purse_readmodel` and `test_fill_accounting` also have the script config that names
  the controllers, and the bot's copy of the account's connector file. Their Docker says when the container was started last.
- The route that removes a container stops it first. So the stand-ins of `test/test_remove_container_is_api_managed.py` and of
  `test_bot_behind_the_vpn` can be stopped, and `test_on_the_nas_a_bot_can_still_be_removed` expects two looks at the container, both by
  the name of the bot.
- A deployment writes the markets of the controllers into the run, and the retirement compares them with the files. So the runs that
  `seed_bot_run` makes have them, and the evidence in `test_retirement_does_not_confirm_while_an_order_waits_for_cancellation` too.
- The archiver asks its caller once more right before it deletes the folder (`before_delete`). The stand-ins for it take that argument, and
  those for the routes in `routers/docker.py` call it, because the container is removed there. The containers in
  `test/test_clean_exited_containers_is_api_managed.py` and `test/test_docker_routes_report_failure.py` can be read again and have `attrs`.
  `test_every_step_uses_the_name_of_the_container` expects a third look at the container.

API-3.3 changes no entry. The copied check of the ladder's state file gives the engine's answer, a purse journal is compared with the
one of the retirement, and an SQLite database goes over with its companions. New: `tests/test_ledger_contract_with_engine.py`, which gives
the same files to the engine's own check and to the copy and compares the copied constants, and `tests/test_files_stand_alone.py`. The
other new tests are in `test_copyforward_purse_plan` (sections 11 to 13), `test_copyforward_copyset` (`TestSqlite`, and `TestExtraPaths`
for a database that `resume_extra_paths` names), `test_copyforward_router` (the warnings of a refused preview) and `test_purse_readmodel`
(the harvest names the journal). The tests of links make real ones. Where Windows does not allow a link to a file, a file is taken for
one, so they never skip. Tests that changed:

- `test_non_int_version_rejected` demanded that a `schema_version` of `"10"` or `10.0` is refused. The engine accepts both, and a file that
  it accepts must not be refused. `test_a_version_that_the_engine_reads_as_a_number_is_accepted` demands that; the other values stay refused.
- `test_copyforward_router.py` put a stand-in for the engine's Gateway connector into `sys.modules` and left it there. It was not needed:
  `services/unified_connector_service.py` manages without that module. The stand-in is gone, no assertion changed.
- `test_purse_readmodel.py` (`asgi_main`) and `test_lifespan_aborts_when_schema_not_at_head` of `test_migrations` loaded the application with a
  stand-in for `logfire`, which then stayed in it for the files after them. `logfire` is a declared dependency; both load the real one.
- `test_packaging.py` leaves nothing behind: it reads files and imports none of them. Whoever runs it together with another file sees a failed
  run because of its lock file test, which is in the quarantine. `test_files_stand_alone` leaves that one out.

API-4.1 changes no entry. A resumed bot is told the script configuration of its predecessor, a new bot has 60 seconds to stop, a bot only
starts in the network of the container in whose network the API itself is, `start-bot` waits for the answer of the bot, a deployment with a
controller that would never start is refused, and the list of open orders is complete by its number of rows. New:
`tests/test_api_meets_the_bot.py` for the first, the second and the fourth. The others are in `test_bot_behind_the_vpn`,
`test_docker_service_deploy` and `test_proven_stop`. Tests that changed with the rule:

- The API's own container is now looked up at each start of a bot. `tests/docker_stand_in.py`, `test_bot_behind_the_vpn`,
  `test/test_deploy_controllers_path_traversal.py` and `test/test_docker_routes_report_failure.py` have one, in the network of the VPN container.
- `test_a_vpn_container_that_is_replaced_while_the_bot_is_staged` demanded that the bot starts behind the new VPN container. The API is
  still in the network of the old one then, so it demands the refusal, and that nothing is left.
- The controller files of the tests that deploy have a `controller_type`, as every real one has: `test_copyforward_*`,
  `test_docker_service_deploy` and `test/test_deploy_controllers_path_traversal.py`. Without it they are refused now.
- The golden arguments of `test_copyforward_e2e` have one more, `stop_timeout`.
- The stand-ins for a container take the time to stop, and `test_proven_stop` and `test/test_docker_routes_report_failure.py` check it.
- The run in `test_copyforward_p2_path_contract` has the name of its script configuration, as the route writes it. The test demands a
  preview without warnings, and a source that does not tell that name gives one.
- `test_no_command_reaches_the_bot` also looks at the way that waits for an answer, because a start goes that way now. It hands the start a
  stand-in for the Docker service: a start is only sent to a bot whose container is in the network of the VPN container.
- `test_mismatch_aborts_the_deploy_before_any_mutation` (`test_copyforward_p6_coupling_drift`) has a VPN container that is ready. A deployment
  looks at the mounts of the API after it, because an API that takes the VPN container for its own would read the mounts of that one.

## What only PostgreSQL can prove

- The comparison with the baseline (`database/baseline_adoption.py`) runs here on SQLite. On PostgreSQL it goes through asyncpg
  and sees the tables on the search path of the user in `DATABASE_URL`. To be run once against a copy of the real database.
- Revision `0005` as a whole or not at all. PostgreSQL runs an upgrade in one transaction, so a failure leaves the database at
  `0004` with nothing of `0005` in it. SQLite keeps the statements before the failure. The same holds for the downgrade.
- Revision `0005` on a copy of the real database with its rows: the upgrade through asyncpg, then `alembic check`, which compares
  the result with the models as PostgreSQL reports it. Here only the text of the statements for PostgreSQL is compared.
- The lock. The new column needs an exclusive lock on `gateway_clmm_positions` for a moment. Another project that is reading that
  table in a long transaction makes the upgrade wait.
- The lock of the downgrade. Before it looks for rows it takes `LOCK TABLE ... IN ACCESS EXCLUSIVE MODE` on the four tables and on
  `gateway_clmm_positions`. Here only the statement and its place before the checks are tested. To be run once with a second session
  that has an uncommitted row in `request_idempotency`: the downgrade waits, and refuses after the commit.
- The lock of a fill. `OrdersRecorder` reads the order with `FOR UPDATE` before it inserts the trade, whose foreign key takes a
  `KEY SHARE` lock on the same row. Here only the statement and its place before the insert are tested. To be run once with two
  processes that record two different fills of one order at the same time: the second waits, and both fills are in the total.
- The second attempt of a retirement's final write (`BotRunRepository.finalize_bot_run_retirement`) while the first is still being
  committed. Its update waits for the lock of the first and then wins, because it writes the retirement status in any case. Here the
  first is put between the read and the write of the second on one connection. To be run once with two sessions.
- Quantities in full. SQLite stores a `Numeric` as a float, so only the Decimal that is handed over is tested here. To be read back
  once from PostgreSQL: a fill of 0.00000001 after one of 1000000000.

The nine tests of the last group depend on process control, timing or a Gateway service. They stay in the list until the
rehearsal in the Linux image has run them.

## What only a real Docker daemon can prove

- API-3.1 compares the network of a new bot with the text `container:` and the id of the VPN container, as the bot was created with
  it. The daemon has to report it back in the same form. If it does not, every new bot is stopped and removed at once, and none
  trades past the VPN. To be run once with a real bot, together with `no-new-privileges`.
- Bots from before API-3.1 were created with the text of the setting, so with the **name** of the VPN container if that is what it
  had. `POST /docker/start-container` starts a stopped bot only when Docker reports the id of the present VPN container as its
  network. When Docker kept the name, the bot is refused (409) and has to be deployed again: Docker would look the name up during the
  start, and it can belong to another container by then. What Docker kept is to be read once from such a bot.
- API-4.1: that the API finds its own container (`_self_container_id` in `services/docker_service.py`). It goes by the variable `HOSTNAME`, or
  else by the host name. A container in the network of another one has the host name of that one, so the API needs `HOSTNAME` in its
  environment with the name of its **own** container. Without it no bot starts, and the refusal (409, `VPN_NOT_READY`) says so. Docker then
  has to report `HostConfig.NetworkMode` of the API as `container:` and the id or name of the VPN container. To be seen once with the
  first deployment in the stack.
- API-4.1: that Docker keeps the stop timeout of a new bot: `docker inspect` shows `StopTimeout` 60 in its `Config`. Here only what the
  installed Docker library would send is tested.
- API-3.4: that the image builds at all, with the updates of the distribution and the digests in the `FROM` lines, and that uv writes
  the engine into `uv.lock` as `scripts/engine_common.sh` reads it (`check_locked_engine`: version, `source = { path = ... }`, and
  `wheels` with one line, `{ filename = ..., hash = "sha256:..." }`). If uv writes it in another form, both scripts refuse and
  change nothing. Also that the wheel of the engine fits the glibc 2.36 of Debian Bookworm: only uv finds that out, in the build.

## What only the real exchange and a real bot can prove

- **Settled 2026-12-24 with read-only requests on the owner's account** (`services/open_orders_source.py`): `GET /account/orders` filters by `market`, also written `DASH_USDT`, and takes no notice of `symbol`. Without `status` it lists only the active
  orders. It gives up to 3000 orders in one answer, newest first; `skip` is taken off inside `limit`, so there is no second page. A row has `symbol` and `userProvidedId` and no `market`. Before that, API-3.2 asked with `symbol` and
  counted the orders of every bot on the account for every pair. Not proven yet, because there was none: that `active` includes an order that is filled in part. The API looks through the newest 3000 orders in any state as well.
- The stop record of a real bot over MQTT, from the first status after the stop to `stop_complete`. Here a stand-in sends it, with the
  format of `upgrade/ENGINE_REFERENCE.md`; that the engine's reply takes that format is tested with its own class.
- API-3.3: the state file and the journal "of the build that runs today" (`tests/ledger_fixtures.py`, `running_build_ledger` and
  `running_build_journal`) are put together from the fields that the engine checks. Nobody here has a file of a real bot, so that a file
  which today's build has **written** is accepted is not proven. To be run once for each bot that runs today, after it was retired and
  before its successor is deployed: the preview (`POST /bot-orchestration/deploy-v2-controllers/resume-preview`). It refuses a bot that
  still runs. It has to show the controller as `copied`, and the journal as `copied` with a `retired_sha256`. It changes nothing, so
  a refusal costs nothing. The bot of today's build does not send the stop record, so its retirement is not verified and the preview needs
  `resume_accept_ungraceful: true`. Look for open orders on the exchange first.
- API-4.1: that a resumed bot books a late fill of an order that its predecessor left open. The API only passes the name on, in
  `RESUMED_FROM_SCRIPT_CONFIG`; the engine has to read it. An engine that does not know the variable ignores it.
- API-4.1: the answer of a real bot to `POST /bot-orchestration/start-bot` after `stop-bot`. With `async_backend: true` the engine answers
  before the strategy runs, so a success then says that the start was accepted.

## Known weaknesses, written down and not fixed

- Two bots, one named X and one named `hummingbot-X`, and somebody has replaced a folder of X by hand: a request to stop X then finds no bot of this name that is sound, and takes `hummingbot-X`. Do not use both names.
- If the newest run of a bot is deleted through the API, its purse snapshot loses the number of the run (`ON DELETE SET NULL`), and the page shows the snapshot of the run before as the newest. Do not delete runs.
- `run_tracking`: if the row of a deployment in `bot_runs` cannot be written, the deployment still counts as successful. After each deployment, look whether the run is listed.
- Two commands at the same time, while the API loads a connector (at its start, or since 2026-12-24 when it asks the exchange about a stopped bot): if the keys of that account are replaced in those seconds, the API goes on with the old
  keys until its next start, and a later bot with the new keys could be called verified after a question to the old account. If the account is deleted in those seconds, the connector stays until the API ends. Do not change keys or accounts
  while a bot is being stopped, and start the API again after a change of keys.
- The API starts the parts of a NonKYC connector one by one and not with `start_network`. After an interruption of its stream, that connector places no new orders of the API itself until the API starts again. Questions, balances and bots
  are not concerned. It belongs to HB-7.

- API-4.1: file names that no one uses, for which no check was built: a state file that is called like the resume manifest
  (`resume.manifest.json`), one whose name ends in a slash, and two state files whose journals get the same name.
- API-4.1: a bot whose predecessor never ran, because its container could not be started, is told the script configuration of that one
  (`_predecessor_script_config` in `services/resume_service.py`). The engine has stored nothing under that name; the orders of the bot before it are
  under an older one. This is the case below in which the folder of a failed deployment is the newest source. Look for open orders on the exchange
  first, as there. `resume_mode: explicit` with the older bot as the source gives the older name.
- API-4.1: when the stack names the VPN container instead of giving its id, Docker keeps the name for the API as well. The API then compares the
  container that has this name now (`_why_the_api_is_not_in_the_network_of` in `services/docker_service.py`). After the VPN container was replaced by
  one with the same name, that is not the one in whose network the API still is, and this is not noticed until the API is created again.
- API-4.1: `start-bot` takes a bot that runs and was created with the **name** of the VPN container (from before API-3.1), as
  `POST /docker/start-container` does (`DockerService.why_no_strategy_may_start`). After the VPN container was replaced, such a bot is still in the
  network of the old one, which is gone, and this is not noticed. It then has no way out, not one past the VPN. Deploy it again.
- API-4.1: one controller file alone whose `id` is blank or no text is refused only for a ladder in a deployment that resumes
  (`_check_controller_configs` in `services/docker_service.py` looks for the same id twice, and two blank ones are the same). The engine
  refuses such an `id`, so that controller does not run.
- API-4.1: a retirement whose Docker does not answer the stop tries it ten times and waits up to two minutes each time
  (`BotsOrchestrator.stop_and_archive_bot`), so it can take 20 minutes until it gives up. The bot then stays in the active list, unverified.

- API-3.3, closed by the operator after its third fix round (21 of 23 points verified; the files that the running build really wrote are now in `tests/fixtures/running_build`). What is left:
  - A source folder that contains a link to one of its own folders: a journal that is reached through the link is not found by its name among the recorded checksums. The bots make no such links.
  - A SQLite main file whose own name ends in `-wal`, or a WAL file that was overwritten with a main file, is taken for the other one. The preview then refuses, or needs `resume_accept_ungraceful`.
  - An owner file beside an unknown state file whose `controller_id` is a list or an object makes the refused preview fail with a server error. Look into the source folder then.

- API-3.3: a purse journal that differs from the one of the retirement refuses the resume, and `resume_accept_ungraceful` does not change that
  (`_plan_purse` in `services/resume_service.py`). A bot that was started again after its retirement has such a journal. It has to be
  retired again, or the journal of the retirement put back.
- API-3.3: the hash of the retirement is compared only when the run is found in the database. Without a database, or for a bot that was
  retired before API-3.2 without a harvest, there is none, and the preview then has no `retired_sha256` at the journal.
- API-3.3: when the archive and the harvest of one retirement stored different hashes, no journal is accepted, because nobody can say which one is
  right. The harvested one is in the table `purse_snapshots` (`records_json`), the other one in the archive. Compare them by hand.
- API-3.3: the harvest of an older build does not name the journal, only the controller id. When two controllers of a bot share an id, every
  hash that was stored has to be there still, as often as it was stored (`_compare_purse_with_retirement`). Two journals that changed
  places are not noticed there. When that harvest has no hash of one of them, it is not known which one, and a journal without a stored
  hash is copied without `retired_sha256` as long as the stored ones are all there. The archive names each file. Which id a journal had is read
  from the controller files of the old bot (`_purses_of_source`). When one of them cannot be read and there is such a hash, the resume is refused.
- API-3.3: a controller file to be deployed that cannot be read, or is no valid YAML, refuses the resume (`_validate_staged_controller_ids`). Before,
  it was passed over with a log line, and nobody compared that controller with the state file that it finds. Since API-4.1 a deployment without a
  resume refuses it too (`_check_controller_configs` in `services/docker_service.py`).
- API-3.3: a journal that `resume_extra_paths` reaches through a link to another folder in `data/` has another name there than at the
  retirement, so a changed one is not noticed (`_check_purse_of_extra_path`). Neither the engine nor the API makes such a link, and
  a bot with one has no archive (see API-3.2 below). Name the real folder.
- API-3.3: a controller without `resume_mode: latest` starts fresh, but not when `resume_extra_paths` names its state file or the folder of it
  (`compute_copy_plan`). The bot would load that file in any case. So the controller is then resumed like one with the flag, with every check,
  and the answer says `RESUMED_BY_EXTRA_PATH`. To let it start fresh, name the other files one by one.
- API-3.3: `resume_extra_paths` refuses a file that cannot be read, and one with an ending of SQLite's companions (`notes-wal`) next to which a
  link `notes` leads out of the source (`_database_of`). It is not known then whether a database belongs to it.
- API-3.3: a link in the place of an SQLite database or of one of its companions refuses the resume, also when it leads to another place in
  `data/` (`_refuse_linked_database`). So does a link in a folder of `resume_extra_paths` that leads out of the source. Put the file itself there.
- API-3.3: a database in a folder below `data/` is only copied when `resume_extra_paths` names it or its folder, as before. The preview does not
  say that it stays behind.
- API-3.3: a state file that no controller file names, whose name does not give its controller and whose `.owner` file cannot be read or leads
  out of `data/`, is not searched for open orders. The preview says so with `ORDERS_NOT_KNOWN` and the name of the file.
- API-3.3: `resume_mode: latest` in a request looks for its source among the newest 1,000 runs, as before (`_collect_latest_candidates`). An older
  one is not found, and the resume is refused. `resume_mode: explicit` finds it.

- API-3.2, closed by the operator after its second fix round (15 of 17 points verified; last review V002, V003, R2-001, R2-002). What is left:
  - A controller file that is changed to another market, traded with, and changed back before the retirement: the check for open orders asks only about the market of today. Do not edit the files of a deployed bot.
  - A bot that somebody restarts between the last look at its container and the removal of its folder, a moment later. The owner works alone and does not restart a bot that is being archived.
  - The look through the whole order history has no deadline of its own; a slow exchange can make a retirement take longer than its limits say.
  - Bulk cleanup says that a container was kept when it was removed and only the renaming of its folder failed. The archive is complete then; remove the folder by hand after comparing.

- API-3.2: only NonKYC can be asked for open orders. A bot with a controller on another exchange, or with one whose file does not name
  `connector_name` and `trading_pair` (arbitrage, for example), is retired but never verified. The evidence names the reason.
- API-3.2: the client id prefix is the one of the engine, so an order of another bot, or one that this API placed itself, counts as the
  bot's when it is on the same account and pair. The retirement is then not verified although the bot left nothing open.
- API-3.2: a bot that does not answer the status request before the stop is not verified, also when its record is clean afterwards: nothing
  then ties the record to the run (`is_of_the_stop` in `services/stop_record_contract.py`). The retirement waits its full time for that.
- API-3.2: a step of the shutdown that failed keeps `stop_complete` false until another stop tries it again. The retirement sends one stop, waits
  `RETIREMENT_QUIESCENCE_TIMEOUT_S`, and goes on unverified as before (`BotsOrchestrator._await_strategy_quiescence`). The evidence has
  the problems that the record named.
- API-3.2: the list `unavailable_fees` of a booking (a fee that the engine had to estimate) is not read. Such a booking counts as done.
- API-3.2: a question to the exchange that fails leaves the run unverified, also when the next one is answered. That is the rule of API-2.1
  for every read (`RETIREMENT_FAILURES` in `database/repositories/bot_run_repository.py`).
- API-3.2: an archive is a copy that is read back, so it needs the space of the instance folder a second time until the folder is deleted. When
  the API is ended in the middle, `bots/archived/.<name>.partial` or `bots/instances/.<name>.archived` can stay. The first is not an
  archive, the routes for archived databases neither list nor open it, and the next attempt replaces it; the second is the rest of a
  folder whose archive is complete.
- API-3.2: when the API is ended after the archive has got its name and before the folder is gone, the next attempt recognises the archive by
  its content (`BotArchiver._copy_and_read_back`). If the bot ran again in between, the folder has changed, and its archive goes into the
  first one as before API-3.2. Nothing is lost, but `resume_mode` refuses to choose between the two (`ARCHIVE_NESTED`).
- API-3.2: a run that was deployed before this change does not say which markets its bot had, so its retirement is not verified. The same
  holds for a bot whose controller files name another pair or connector than at the deployment (`BotsOrchestrator._markets_of_bot`). A
  bot that was changed to another pair, started again with that, and changed back is not noticed: the other pair is not asked for.
- API-3.2: the question to NonKYC reads the whole order history of the pair, 500 orders at a time, twice in each retirement
  (`services/open_orders_source.py`). With a long history the retirement takes longer.
- API-3.2: a link in or below `data/` makes every archive of the bot fail (`_folder_contents` in `utils/bot_archiver.py`), because the archive
  would not hold what it leads to. The container and the folder stay until the link is replaced by the file itself.
- API-3.2: the bot's copy of the connector file has to be the same, byte for byte, as that of the account
  (`BotsOrchestrator._check_keys_of_bot`). When the same keys were entered again after the deployment, the encrypted file differs, and the
  retirement is not verified although the account is the same.
- API-3.2: a stop with `skip_order_cancellation` is remembered by the retirement that follows, whether it came from an interrupted retirement or
  from `POST /bot-orchestration/stop-bot`. The note of the plain stop is written before the command is sent
  (`BotsOrchestrator._note_skipped_cancellation`). It also stands when the command then could not be sent, or when the bot was started
  again after that stop: nobody has seen how the stop ended. Such a run is not verified, although it may have been a clean one.

- The rate limiter (`main.py`, `_ORDER_COUNTERS`) counts a new executor as placing an order, but the stop of one
  (`POST /executors/{executor_id}/stop`) as an ordinary request, 120 a minute, although it cancels what the executor has open. It also
  ends the executor, and a stop that is refused leaves it trading. The swaps of the Gateway (`routers/gateway_swap.py`) count as
  ordinary requests too; the Gateway is retired in the owner's stack.

- API-2.1, two operations on one bot at the same time (last review of the phase, findings R3-001, R3-003 and R3-004). A request to remove a
  container that overlaps with the start of its retirement can pass the check and remove it before it is archived; and a retirement
  can end as verified although one status request to the broker or one read of the purse journal failed on the way and
  succeeded later. The owner works alone: do not remove or restart a bot while it is being archived.

- API-1.3, digits beyond a float (last review of the phase, findings 001, 005, 006 and V001). Amounts and prices that differ only from about the
  17th significant digit on can be treated as equal: a recorded 0.299999999999999989 counts as a complete order of 0.3, a fill
  of 0.000000000000000006 can vanish from an order's total, and two fills **without an exchange trade id** whose prices differ
  only there count as one, or, for a row of an older build, as two. NonKYC gives every trade an id, so the fallback that the
  last case needs is not used there. The trades themselves are stored in full.

- The API calls the connector's order status update but never its trade recovery, so a fill that the user stream missed is not
  recovered for an order that the API placed itself. The bots are not affected; they run the whole polling loop.
- `AccountsService.order_status_polling_loop` runs every minute but only writes the states the connector already holds. The
  exchange is asked for open orders in `update_account_state_loop`, every `account_update_interval` minutes (default 5). An
  order update that the user stream missed can therefore be that late in the database.
- `trades.fee_paid` is NOT NULL (`database/models.py`, revision 0001). A trade whose fee is not known therefore still gets 0, and
  only the missing `fee_currency` tells it from a fee of zero. `orders.fee_paid` is NULL in that case. It needs a revision that
  makes the column nullable.
- `OrderRepository.to_dict` returns `fee_paid: null` for an order with a fee of zero as well as for one with an unknown fee. The
  database tells them apart, the answer of the API does not.
- An order that completed after a lost fill keeps its status until something asks the exchange again.
  `UnifiedConnectorService._sync_orders_to_database` only looks at the orders the connector still tracks; for one that it has let go,
  that is the reconciliation at the next start, also when the first status poll of that start retires the order again. It settles the
  status, not the missing fill. Until then the order counts as active in the API's own table. A connector
  that is created later, for example after a change of its keys, is not reconciled before the next start.
- `OrderRepository.update_order_fill` derives the status from the amounts. A partial fill that is recorded after the cancellation of
  its order (`OrdersRecorder._handle_order_cancelled` does not wait for fills) turns CANCELLED into PARTIALLY_FILLED. The amounts are
  right, but the order counts as active until the reconciliation at the next start.
- `OrdersRecorder` knows a fill without an exchange trade id by order, time, amount and price. Two such fills of one order that agree
  in all four cannot be told from one that is delivered twice, and are taken for one. A fill with an exchange trade id, as NonKYC
  gives, is not affected.
- `POST /bot-orchestration/stop-bot` (`routers/bot_orchestration.py`, `stop_bot`) marks the run as STOPPED as soon as the broker has
  taken the command, without an answer of the bot. The run stays UNVERIFIED, so no successor copies its state forward without the
  override, but its status claims a stop that nobody has seen. A retirement that follows and fails leaves that status as it is.
- A retirement whose last write fails keeps the evidence of the write before it. When that write was to name the failure (the stop
  could not be sent, the container did not exit), the reason is only in the log. The run stays UNVERIFIED with its old status, and
  the bot stays in the active list. After a finished retirement the final write is tried twice; when both fail, the container is
  gone and archived, but the run still says RUNNING or CREATED (`BotsOrchestrator._finalize_retirement`). If the database had
  committed the first of the two and only its answer was lost, the run says what that write said, also VERIFIED.
- When a retirement cannot remove the container after its archive, or the API restarts between the two, the exited container stays without an
  instance folder. No route of the API removes it then: the retirement and the routes in `routers/docker.py` all ask for the
  folder. The retirement names the reason. The data is in the archive; the container has to be removed with Docker itself.
- Two bots of this API whose names differ only by the prefix `hummingbot-`: once "X" is retired and its container is gone, a request
  for "X" means "hummingbot-X", because that is then the only match (rule of API-2.1, `BotsOrchestrator.resolve_bot_name`). A
  request that is repeated after the end of the first retirement therefore retires the other bot. During the retirement it is refused.
- `clean_exited_containers` in `services/docker_service.py` and the routes in `routers/docker.py` that stop, start and remove take every
  container for one of this API whose name has a folder under `bots/instances`. A folder whose container was removed with Docker itself
  stays, so another container that gets the same name is taken for that bot. The retirement asks for more: the container must have
  that folder mounted from the host path that `BOTS_PATH` gives. So a bot that was deployed with another `BOTS_PATH` cannot be
  retired by its route, nor can one on Docker Desktop when that reports the host path in another form. The refusal touches nothing.
- API-3.2: the cleanup of exited containers and the route that removes one archive the folder first and are no retirement. They do not copy the
  purse journal into the read model (it is in the archive), they write nothing into the run, and nothing is verified. They remove the
  container when the archive is complete and only then delete the folder. A container that was started meanwhile, or that Docker does
  not remove, stays with its folder; the archive is taken back, and the request can be made again.
- A container that is started again with Docker itself during a retirement is noticed by the time of its last start, which Docker keeps
  (`BotsOrchestrator._runs_since_before`). That goes by the clock of the machine: when the clock is set back in between, a new start
  can look older than the retirement. The last look comes right before the folder is deleted. A start between the two is not seen; then
  Docker does not remove the container, because it runs, and only the folder is gone.
- A deployment whose container cannot be started, or that has no configuration password, answers `success: false` after the instance has
  got its name (`DockerService._run_instance_container`). The folder is complete, but no container runs on it, and it stays under
  `bots/instances` with the script config of the route. The same folder stays when Docker does not answer the start and the bot does
  not run (500), when the VPN container fails while Docker creates the bot (409), and when a bot is stopped and removed because it is
  not known to be in the network of the VPN container (409). The next deployment gets another name. But with
  `resume_mode: latest` in a controller file, the ledger that was copied into this folder is now the newest one, and no run tells
  how it ended: the next deployment takes it as its source and refuses with `UNGRACEFUL_SOURCE`. Keep the folder, it can hold the
  only record of what the bot did before it was removed. Look for open orders on the exchange, then deploy with
  `resume_accept_ungraceful: true`, which copies from this folder. A request with `resume_mode: latest` goes by the recorded runs
  and does not see the folder, unless the database cannot be read.
- `POST /docker/pull-image/` (`services/docker_service.py`, `pull_image_async`) still lets the daemon fetch any image but a bot's, also on
  the NAS. The daemon does that from the network of the machine, not through the VPN. An image of the repository of
  `DOCKER_BOT_IMAGE` is refused, and no bot starts from another one. `setup.sh` still fetches the public image
  `hummingbot/hummingbot:latest`, which is no longer used.
- Between the last check of the VPN container and the start of a bot there is one call to Docker. Docker itself refuses the start when
  the container of that id is gone or does not run; that it became unhealthy in that moment is not seen.
- `POST /docker/stop-container` (`DockerService.stop_container`) takes an id for a name, as Docker does. An old folder under
  `bots/instances` whose name is the beginning of another container's id makes the route stop that container. The start and the removal
  ask for the exact name. The names that a deployment gives contain a dash and are never an id.
- `POST /gateway/stop` (`routers/gateway.py`) is not refused on the NAS. It starts and replaces nothing.
- The network of a bot is read back once, right after its start (`DockerService._run_instance_container`). It cannot change for a
  container that exists. What the VPN container itself lets out is its own matter: the API sees only that it runs and is healthy.
- `POST /bot-orchestration/deploy-v2-controllers/resume-preview` (`services/resume_service.py`, `preview_resume`) does not ask for the VPN
  container or the image. It can promise a deployment that is then refused.
- `make build` (`Makefile`) and `.github/workflows/docker_buildx_workflow.yml` still build under upstream's name with the tag `latest`, and
  `.github/workflows/ci.yml` installs from the lock file. The wheel of the engine is not in Git, so both workflows fail once the
  lock file names it. The image of the owner's stack comes from `scripts/build_image.sh` only.
- `scripts/set_engine.sh` runs uv in an image that is named by its tag, not by a digest. What it writes is checked for the engine
  only; the versions of the other packages are printed for the owner to read before the commit.
- `POST /docker/remove-container` (`routers/docker.py`, `remove_container`) stops a bot that still runs with Docker's own stop. Nobody waits
  until it has cancelled its orders, and nothing looks for them afterwards. Before API-3.2 it killed the bot, so this is no worse, but a
  bot that trades belongs to the retirement. This route is what is left after a retirement whose archive failed: the bot has exited
  and left the active list, so the retirement cannot be repeated by its own route.
