"""API-4.1: what the API tells a bot, and what it hears from it.

A resumed bot is told the script configuration of its predecessor, every new bot gets a minute to stop, and a start waits for the
answer of the bot and is only sent to one behind the VPN. The other points of that phase are tested where their rules were before:
the container in whose network the API is in ``test_bot_behind_the_vpn.py``, the controller files in
``test_docker_service_deploy.py`` and the list of open orders in ``test_proven_stop.py``.
"""
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import docker
import pytest
from docker.errors import DockerException, NotFound
from pydantic import ValidationError
from requests.exceptions import ReadTimeout
from sqlalchemy import update

from database.models import BotRun
from database.repositories.bot_run_repository import BotRunRepository
from docker_stand_in import VPN_ID, VPN_NAME, with_vpn
from models import StartBotAction
from routers.bot_orchestration import start_bot
from services import docker_service
from services.resume_service import preview_resume
from test_copyforward_controller_flag import (  # noqa: F401
    P3_CID,
    P3_CID2,
    P3_FLAGGED_FILE,
    P3_LEDGER,
    P3_LEDGER2,
    P3_SCRIPT,
    P3_SRC_LINEAGE,
    P3_SRC_OLD,
    _p3_client,
    _p3_deployment,
    _p3_graceful_repo,
    _p3_read_manifest,
    _p3_service,
    _p3_write_script,
    _p3_write_source,
    _p3_write_template,
    p3_bots,
    p3_security,
)
from test_retirement_fsm import (  # noqa: F401
    StubArchiver,
    StubMQTT,
    bot1_folder,
    bots_dir,
    db,
    evidence_of,
    fetch_run,
    host_bots_path,
    make_orchestrator,
    no_sleep,
    rpc_reply,
    run_fsm,
    seed_bot_run,
)

# ===========================================================================
# RESUMED_FROM_SCRIPT_CONFIG
# ===========================================================================

VARIABLE = "RESUMED_FROM_SCRIPT_CONFIG"
CONFIG = "NAME-20261224-201530-123456-a1b2c3.yml"

# "latest" finds this source by its base name, and a controller with the flag finds it by its ledger.
SOURCE, BASE_NAME = P3_SRC_LINEAGE, "DASH_DEPLOY_V1"

WAYS = {
    "explicit": {"resume_mode": "explicit", "resume_from": SOURCE},
    "latest": {"resume_mode": "latest"},
    "controller_flag": {"resume_mode": "off"},
}


@pytest.fixture
def new_bot(p3_bots, p3_security):  # noqa: F811
    """The bots/ folder with everything that the new bot is made of. Its one controller has the flag to resume."""
    _p3_write_template(p3_bots, P3_FLAGGED_FILE, P3_CID, flagged=True)
    _p3_write_script(p3_bots, [P3_FLAGGED_FILE])
    return p3_bots


def write_source(bots, name=SOURCE, tree="instances", script_configs=()):
    folder = _p3_write_source(bots, name, [(P3_LEDGER, P3_CID)], tree=tree) / "conf" / "scripts"
    folder.mkdir(parents=True)
    for script_config in script_configs:
        (folder / script_config).write_text("controllers_config: []\n")


def run_of(name=SOURCE, config_name=None):
    """The repository with the one run of a source that stopped cleanly."""
    repo = _p3_graceful_repo(name)
    repo.get_bot_runs.return_value[0].config_name = config_name
    return repo


async def preview_and_deploy(bots, repo, **overrides):
    """The answers of the preview and of the deployment, and the variables that the new bot got."""
    created = {}
    client = _p3_client(on_run=lambda **kwargs: created.update(kwargs))

    @asynccontextmanager
    async def session():
        yield MagicMock()

    preview = await preview_resume(deployment=_p3_deployment(instance_name=BASE_NAME, **overrides), bots_path=bots,
                                   docker_client=client, bot_run_repo=repo)
    service = _p3_service(client, db_manager=SimpleNamespace(get_session_context=session))
    with patch("database.BotRunRepository", return_value=repo):
        response = await service.create_hummingbot_instance(_p3_deployment(**overrides))
    assert response["success"] is True
    return preview, response, created["environment"]


def warnings_of_an_unknown_name(warnings):
    return [warning for warning in warnings or [] if warning["code"] == "PREDECESSOR_SCRIPT_CONFIG_UNKNOWN"]


@pytest.mark.parametrize("config_name, in_the_folder", [
    (CONFIG, "another.yml"),
    (CONFIG.removesuffix(".yml"), "another.yml"),  # the run keeps the form of the request, the bot gets a file name
    (None, CONFIG),
], ids=["run", "run_without_extension", "folder"])
@pytest.mark.parametrize("tree", ["instances", "archived"])
@pytest.mark.parametrize("way", WAYS)
async def test_a_resumed_bot_is_told_the_script_config_of_its_predecessor(new_bot, way, tree, config_name, in_the_folder):
    write_source(new_bot, tree=tree, script_configs=[in_the_folder])
    archive = {"resume_from_archive": tree == "archived"} if way == "explicit" else {}

    preview, response, environment = await preview_and_deploy(new_bot, run_of(config_name=config_name), **WAYS[way], **archive)

    manifest = _p3_read_manifest(new_bot)
    assert (manifest["source_instance"], preview["resolved_source"]["origin"]) == (SOURCE, tree)
    assert environment[VARIABLE] == CONFIG
    assert environment["SCRIPT_CONFIG"] == P3_SCRIPT  # its own is another one
    assert (manifest["resumed_from_script_config"], preview["resumed_from_script_config"]) == (CONFIG, CONFIG)
    for warnings in (preview["warnings"], response.get("resume_warnings"), manifest["warnings"]):
        assert warnings_of_an_unknown_name(warnings) == []


@pytest.mark.parametrize("overrides, name", [
    (WAYS["controller_flag"], "newer.yml"),
    ({"resume_mode": "explicit", "resume_from": P3_SRC_OLD}, "older.yml"),
], ids=["controller_flag", "explicit"])
async def test_the_name_is_of_the_source_that_was_used(new_bot, overrides, name):
    """Without any run, as after a loss of the database."""
    write_source(new_bot, P3_SRC_OLD, script_configs=["older.yml"])
    write_source(new_bot, SOURCE, script_configs=["newer.yml"])

    preview, _, environment = await preview_and_deploy(new_bot, AsyncMock(get_bot_runs=AsyncMock(return_value=[])), **overrides)

    assert (environment[VARIABLE], preview["resumed_from_script_config"]) == (name, name)


@pytest.mark.parametrize("config_name, script_configs", [
    (None, []),
    (None, ["a.yml", "b.yml"]),
    (None, ["a.yaml"]),
    (None, ["a b.yml"]),
    # A run that names something else is not put right with the folder: one of the two is wrong, and nobody knows which.
    ("../a.yml", ["a.yml"]),
    ("scripts/a.yml", ["a.yml"]),
    ("a b.yml", ["a.yml"]),
    ("a.py", ["a.yml"]),
], ids=["nothing", "two_files", "other_ending", "space_in_the_folder", "way_up", "folder_in_the_name", "space", "script"])
async def test_without_a_plain_file_name_the_bot_is_deployed_and_a_warning_says_so(new_bot, config_name, script_configs):
    write_source(new_bot, script_configs=script_configs)

    preview, response, environment = await preview_and_deploy(new_bot, run_of(config_name=config_name), **WAYS["explicit"])

    assert VARIABLE not in environment
    manifest = _p3_read_manifest(new_bot)
    assert (manifest["resumed_from_script_config"], preview["resumed_from_script_config"]) == (None, None)
    for warnings in (preview["warnings"], response["resume_warnings"], manifest["warnings"]):
        [warning] = warnings_of_an_unknown_name(warnings)
        assert warning["source_instance"] == SOURCE
        assert VARIABLE in warning["message"]


@pytest.mark.parametrize("script_configs", [[], ["a.yml", "b.yml"]], ids=["no_file", "two_files"])
@pytest.mark.parametrize("way", WAYS)
async def test_the_name_in_the_run_counts_also_after_a_stop_that_is_not_proven(new_bot, way, script_configs):
    """The owner accepts such a source with ``resume_accept_ungraceful``. It is the one that can have left orders open, and
    its folder does not tell the name here."""
    write_source(new_bot, script_configs=script_configs)
    repo = run_of(config_name=CONFIG)
    repo.get_bot_runs.return_value[0].retirement_status = "UNVERIFIED"

    preview, response, environment = await preview_and_deploy(new_bot, repo, resume_accept_ungraceful=True, **WAYS[way])

    manifest = _p3_read_manifest(new_bot)
    for report in (preview["guard_report"], manifest["guard_report"]):
        assert any("UNGRACEFUL SOURCE ACCEPTED" in warning for warning in report["warnings"])
    assert environment[VARIABLE] == CONFIG
    assert (manifest["resumed_from_script_config"], preview["resumed_from_script_config"]) == (CONFIG, CONFIG)
    for warnings in (preview["warnings"], response.get("resume_warnings"), manifest["warnings"]):
        assert warnings_of_an_unknown_name(warnings) == []


@pytest.mark.parametrize("flagged, ledger", [(False, (P3_LEDGER, P3_CID)), (True, (P3_LEDGER2, P3_CID2))],
                         ids=["not_asked_to_resume", "first_run"])
async def test_a_bot_that_resumes_nothing_is_told_nothing(p3_bots, p3_security, flagged, ledger):  # noqa: F811
    _p3_write_template(p3_bots, P3_FLAGGED_FILE, P3_CID, flagged=flagged)
    _p3_write_script(p3_bots, [P3_FLAGGED_FILE])
    _p3_write_source(p3_bots, SOURCE, [ledger])

    preview, response, environment = await preview_and_deploy(p3_bots, run_of(config_name=CONFIG), resume_mode="off")

    assert environment["SCRIPT_CONFIG"] == P3_SCRIPT
    assert VARIABLE not in environment
    assert "resumed_from_script_config" not in preview
    assert warnings_of_an_unknown_name(response.get("resume_warnings")) == []


# ===========================================================================
# The time to stop
# ===========================================================================

@pytest.fixture
def real_docker(tmp_path, monkeypatch):
    """The client of the installed docker package, which knows one container. It reaches no daemon: a test replaces the last
    step before the wire. It gets an empty configuration, so that it does not read the one of this machine."""
    folder = tmp_path / "docker_config"
    folder.mkdir()
    (folder / "config.json").write_text("{}")
    monkeypatch.setenv("DOCKER_CONFIG", str(folder))
    client = docker.DockerClient(base_url="tcp://127.0.0.1:1", version="1.43")
    client.api.inspect_container = lambda container: {
        "Id": "b0" * 32, "Name": "/bot1", "State": {"Status": "running"},
        "HostConfig": {"NetworkMode": f"container:{VPN_ID}"}}
    yield client
    client.close()


async def test_a_new_bot_gets_a_minute_to_stop(new_bot, real_docker):
    """What the installed docker package makes of the arguments of the deployment. Without the change to its list it refuses
    the time to stop as unknown."""
    sent = []

    def create(config, *args, **kwargs):
        sent.append(config)
        return {"Id": "b0" * 32}

    real_docker.api.create_container_from_config = create
    real_docker.api.start = MagicMock()
    client = _p3_client()
    client.containers.create = real_docker.containers.create

    response = await _p3_service(client).create_hummingbot_instance(_p3_deployment())

    assert response["success"] is True
    [config] = sent
    assert config["StopTimeout"] == 60
    # The other arguments still get there.
    assert config["HostConfig"]["NetworkMode"] == f"container:{VPN_ID}"
    assert config["HostConfig"]["SecurityOpt"] == ["no-new-privileges"]
    assert f"SCRIPT_CONFIG={P3_SCRIPT}" in config["Env"]
    real_docker.api.start.assert_called_once()


@pytest.mark.parametrize("stop", ["stop_container", "stop_for_removal"])
def test_a_stop_is_waited_for_longer_than_the_bot_may_take(real_docker, stop):
    real_docker.api._post = MagicMock()

    getattr(_p3_service(real_docker), stop)("bot1")

    [call] = real_docker.api._post.call_args_list
    assert call.kwargs["params"] == {"t": 60}
    assert 60 < call.kwargs["timeout"] < 600


async def test_a_retirement_ends_when_docker_does_not_answer_the_stop(db, bot1_folder, no_sleep, real_docker):  # noqa: F811
    real_docker.api._post = MagicMock(side_effect=ReadTimeout("no answer"))
    await seed_bot_run(db, run_status="RUNNING")
    orch, archiver = make_orchestrator(db, StubMQTT()), StubArchiver()

    await run_fsm(orch, _p3_service(real_docker), archiver)

    run = await fetch_run(db)
    assert real_docker.api._post.call_count == 10
    assert "did not exit after 10 stop attempts" in evidence_of(run)["failure"]
    assert (run.run_status, archiver.archived) == ("RUNNING", [])
    assert "bot1" in orch.active_bots and orch.stopping_bots == set()


# ===========================================================================
# start-bot
# ===========================================================================

def docker_with_bot1(network=f"container:{VPN_ID}"):
    """The real service. Its Docker knows the VPN container, that of the API, and that of the bot, which runs."""
    bot = MagicMock(attrs={"State": {"Status": "running"}, "HostConfig": {"NetworkMode": network}})
    bot.name = "bot1"
    client = MagicMock()
    client.containers.get.return_value = bot
    return _p3_service(with_vpn(client))


async def start(db, mqtt, docker_manager=None, **fields):  # noqa: F811
    return await start_bot(
        StartBotAction(bot_name="bot1", **fields), make_orchestrator(db, mqtt), docker_manager or docker_with_bot1())


@pytest.mark.parametrize("conf, config_name, sent", [
    ("another", "deployed.yml", "another.yml"),
    ("another.yml", "deployed.yml", "another.yml"),
    ("", "deployed.yml", "deployed.yml"),
    (None, "deployed.yml", "deployed.yml"),
    (None, "deployed", "deployed.yml"),
    (None, None, "bot1.yml"),
], ids=["request", "request_with_extension", "empty_request", "run", "run_without_extension", "folder"])
async def test_a_start_names_the_script_config(db, bot1_folder, conf, config_name, sent):  # noqa: F811
    await seed_bot_run(db)
    async with db.get_session_context() as session:
        await session.execute(update(BotRun).values(config_name=config_name))
    mqtt = StubMQTT(before=rpc_reply(200))

    answer = await start(db, mqtt, conf=conf, script="old_script.py", log_level="INFO", async_backend=True)

    assert answer == {"status": "success", "response": {"success": True, "status": 200, "msg": ""}}
    assert mqtt.commands == [("bot1", "start", {
        "log_level": "INFO", "v2_conf": sent, "is_quickstart": False, "async_backend": True})]


@pytest.mark.parametrize("conf", [
    "../controllers/ladder", "scripts/a.yml", "/conf/a.yml", "C:\\conf\\a.yml", "..", "a b.yml", ".yml",
], ids=["way_up", "folder", "absolute", "drive", "dots", "space", "no_name"])
async def test_a_start_takes_only_the_name_of_a_file(db, bot1_folder, conf):  # noqa: F811
    """As the deployment does. The bot looks for it in its own conf/scripts."""
    mqtt = StubMQTT(before=rpc_reply(200))

    with pytest.raises(ValidationError, match="Invalid conf"):  # the application answers 422
        await start(db, mqtt, conf=conf)

    assert mqtt.commands == []


async def test_a_start_waits_for_the_strategy_unless_the_caller_wants_it_otherwise(db, bot1_folder):  # noqa: F811
    """With ``async_backend`` the bot answers before its strategy runs, and a refusal would come too late to be seen."""
    mqtt = StubMQTT(before=rpc_reply(400, "the strategy check failed"))

    answer = await start(db, mqtt)

    assert mqtt.commands == [("bot1", "start", {
        "log_level": None, "v2_conf": "bot1.yml", "is_quickstart": False, "async_backend": False})]
    assert answer == {"status": "error", "response": {
        "success": False, "message": "Bot bot1 refused the start: the strategy check failed",
        "status": 400, "msg": "the strategy check failed"}}


@pytest.mark.parametrize("network, starts", [
    (f"container:{VPN_ID}", True),
    # From before API-3.1. It runs, so Docker looks that name up no more.
    (f"container:{VPN_NAME}", True),
    ("host", False), ("bridge", False), (None, False), (f"container:{'ab' * 32}", False),
], ids=["vpn", "vpn_by_name", "host", "bridge", "unknown", "another_container"])
async def test_a_strategy_starts_again_only_in_the_vpn(db, bot1_folder, network, starts):  # noqa: F811
    """The container of a stopped strategy runs on, in the network that it was created with."""
    mqtt = StubMQTT(before=rpc_reply(200))

    answer = await start(db, mqtt, docker_with_bot1(network))

    assert [command for _, command, _ in mqtt.commands] == (["start"] if starts else [])
    assert answer["status"] == ("success" if starts else "error")
    if not starts:
        assert answer["response"]["success"] is False
        assert "is not in the network of the VPN container" in answer["response"]["message"]


def attrs_of(client, name):
    return client.containers.get(name).attrs


def the_vpn_is_down(client):
    attrs_of(client, VPN_ID)["State"]["Status"] = "exited"


def the_api_is_elsewhere(client):
    attrs_of(client, docker_service._self_container_id())["HostConfig"]["NetworkMode"] = "host"


def the_bot_gives(error):
    def happens(client):
        get = client.containers.get.side_effect

        def get_all_but_the_bot(name):
            if name == "bot1":
                raise error
            return get(name)

        client.containers.get.side_effect = get_all_but_the_bot

    return happens


@pytest.mark.parametrize("happens, why", [
    (the_vpn_is_down, "does not run"),
    (the_api_is_elsewhere, "is not in the network of another container"),
    (the_bot_gives(NotFound("no such container")), "Docker has no container 'bot1'"),
    (the_bot_gives(DockerException("500 Server Error for http+docker://localhost")), "Docker could not be asked"),
    (the_bot_gives(ReadTimeout("no answer")), "Docker could not be asked"),
], ids=["vpn_down", "api_elsewhere", "no_container", "error", "no_answer"])
async def test_no_strategy_starts_when_the_bot_is_not_known_to_be_in_the_vpn(db, bot1_folder, happens, why):  # noqa: F811
    docker_manager = docker_with_bot1()
    happens(docker_manager.client)
    mqtt = StubMQTT(before=rpc_reply(200))

    answer = await start(db, mqtt, docker_manager)

    assert mqtt.commands == []
    assert (answer["status"], answer["response"]["success"]) == ("error", False)
    assert why in answer["response"]["message"] and "http+docker" not in answer["response"]["message"]


async def test_a_start_without_the_database_takes_the_name_from_the_folder(db, bot1_folder, monkeypatch):  # noqa: F811
    monkeypatch.setattr(BotRunRepository, "get_bot_runs", AsyncMock(side_effect=RuntimeError("database gone")))
    mqtt = StubMQTT(before=rpc_reply(200))

    assert (await start(db, mqtt))["status"] == "success"
    [(_, _, data)] = mqtt.commands
    assert data["v2_conf"] == "bot1.yml"


async def test_the_refusal_of_the_bot_is_the_answer(db, bots_dir):  # noqa: F811
    """Neither a run nor a folder tells the script configuration of this bot, so the bot itself has to say what is missing."""
    mqtt = StubMQTT(before=rpc_reply(400, "the strategy check failed"))

    answer = await start(db, mqtt)

    [(_, _, data)] = mqtt.commands
    assert data["v2_conf"] is None
    assert answer["status"] == "error"
    assert answer["response"]["success"] is False
    assert "the strategy check failed" in answer["response"]["message"]
    assert (answer["response"]["status"], answer["response"]["msg"]) == (400, "the strategy check failed")


@pytest.mark.parametrize("mqtt, message", [
    (StubMQTT(before=None), "not known whether it started"),
    (StubMQTT(before={"status": 200}), "not known whether it started"),
    (StubMQTT(before=rpc_reply(None)), "not known whether it started"),
    (StubMQTT(published=False), "could not be sent"),
], ids=["silent", "no_envelope", "no_status", "not_sent"])
async def test_a_start_without_an_answer_is_no_success(db, bot1_folder, mqtt, message):  # noqa: F811
    answer = await start(db, mqtt)

    assert answer["status"] == "error"
    assert answer["response"]["success"] is False
    assert message in answer["response"]["message"]
    assert "status" not in answer["response"]  # nothing that looks like a word of the bot
