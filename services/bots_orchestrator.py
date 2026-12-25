import asyncio
import filecmp
import json
import logging
import os
import re
import shutil
import stat
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import docker
import yaml
from docker.errors import NotFound

from database import AsyncDatabaseManager, BotRunRepository, ControllerPerformanceRepository
from database.repositories.bot_run_repository import EARLIER_SKIP
from services.docker_service import DockerService
from services.open_orders_source import OpenOrdersNotAskable, open_orders_on_exchange
from services.purse_harvest import harvest_instance_purses
from services.resume_service import deployed_script_config
from services.stop_record_contract import (
    CANCEL_FAILURES,
    IN_FLIGHT_ORDERS,
    RUN_ID,
    STOP_COMPLETE,
    is_of_the_stop,
    number_of,
    stop_problems,
    stop_record,
)
from utils.bot_archiver import ArchiveError, BotArchiver
from utils.mqtt_manager import MQTTManager

logger = logging.getLogger(__name__)

# Engine RPC status codes — mirrored from the engine's wire contract
# (E:/tradingsoftware/hummingbot/hummingbot/remote_iface/messages.py:
# MQTT_STATUS_CODE — SUCCESS=200, ERROR=400).
MQTT_RPC_SUCCESS = 200
MQTT_RPC_ERROR = 400
# The engine's status handler replies ERROR with exactly this message once
# trading_core.strategy is None (remote_iface/mqtt.py:_on_cmd_status). The
# strategy has stopped then, the shutdown has not: the engine clears the strategy
# in the middle of it, before leftover orders are cancelled and the records are
# written. Only its stop record proves the end (services/stop_record_contract.py).
_NO_STRATEGY_RUNNING = "no strategy is currently running"

# The longest wait for one answer of the exchange about open orders. A long history takes several.
_EXCHANGE_ANSWER_TIMEOUT = 30.0

# The connector name and the pair of each controller at the deployment, in the run's deployment config and in the
# evidence of its retirement.
DEPLOYED_MARKETS = "controller_markets"

# The prefix by which the container name of an older deployment can differ from the name a caller gives.
LEGACY_CONTAINER_PREFIX = "hummingbot-"

# Where a bot finds the conf folder of its instance (DockerService._run_instance_container mounts it there).
BOT_CONF_FOLDER = "/home/hummingbot/conf"

# What Docker says of a container in which no bot runs. "not_found" is the answer of DockerService.
_NOT_RUNNING = ("exited", "dead", "removing", "not_found")


class BotNameError(Exception):
    """A name does not lead to exactly one bot container of this API. The message says why."""


@dataclass(frozen=True)
class RetirementTimeouts:
    """Bounded polling for the acknowledged-retirement state machine (CDX-005).

    Replaces the old fixed 15 s shutdown sleep. Every wait is bounded and
    configurable; hitting a bound never fabricates evidence — the affected
    stage simply stays unconfirmed and the run finalizes UNVERIFIED.
    """

    stop_ack_timeout: float = 30.0
    quiescence_timeout: float = 120.0
    zero_open_orders_timeout: float = 90.0
    fill_drain_seconds: float = 10.0
    poll_interval: float = 2.0

    @classmethod
    def from_env(cls) -> "RetirementTimeouts":
        """Read overrides from RETIREMENT_*_S env vars (blank/missing → default).

        Malformed values raise: a misconfigured timeout should fail the
        retirement loudly (the run stays fail-closed), not silently pick a
        number the operator didn't set.
        """
        def read(name: str, default: float) -> float:
            raw = os.environ.get(name)
            if raw is None or not raw.strip():
                return default
            return float(raw)

        return cls(
            stop_ack_timeout=read("RETIREMENT_STOP_ACK_TIMEOUT_S", cls.stop_ack_timeout),
            quiescence_timeout=read("RETIREMENT_QUIESCENCE_TIMEOUT_S", cls.quiescence_timeout),
            zero_open_orders_timeout=read("RETIREMENT_ZERO_ORDERS_TIMEOUT_S", cls.zero_open_orders_timeout),
            fill_drain_seconds=read("RETIREMENT_FILL_DRAIN_S", cls.fill_drain_seconds),
            poll_interval=read("RETIREMENT_POLL_INTERVAL_S", cls.poll_interval),
        )


class BotsOrchestrator:
    """Orchestrates Hummingbot instances using Docker and MQTT communication."""

    # The UnifiedConnectorService with the API's own connectors. Without it the exchange
    # cannot be asked for open orders, and no retirement is verified.
    connector_service = None

    # When a bot was told by a plain stop to leave its orders on the exchange, by its name. Never
    # changed in place. The run in the database has it too, see _note_skipped_cancellation.
    skipped_cancellations: Dict[str, str] = {}

    def __init__(self, broker_host, broker_port, broker_username, broker_password,
                 db_manager: AsyncDatabaseManager, performance_dump_interval: int = 5, connector_service=None):
        self.connector_service = connector_service
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.broker_username = broker_username
        self.broker_password = broker_password

        # Initialize Docker client
        self.docker_client = docker.from_env()

        # Initialize MQTT manager
        self.mqtt_manager = MQTTManager(host=broker_host, port=broker_port, username=broker_username, password=broker_password)

        # Active bots tracking
        self.active_bots = {}
        self._update_bots_task: Optional[asyncio.Task] = None

        # Track bots that are currently being stopped and archived
        self.stopping_bots = set()

        # Controller performance dump (similar to AccountsService.dump_account_state)
        self.performance_dump_interval = performance_dump_interval * 60  # Convert minutes to seconds
        self._performance_dump_task: Optional[asyncio.Task] = None
        # Shared manager injected from main.py; tables are created once at startup,
        # so no per-service bootstrap is needed here.
        self.db_manager = db_manager

        # Cross-stack scoping (2026-07-13): multiple stacks (hummingbot, hummingbot_us)
        # share ONE Docker daemon on the host. Discovery by image name alone adopted the
        # OTHER stack's bot containers too — they publish MQTT to their own stack's
        # broker, so they surfaced here as permanently "stopped" phantoms whose stop
        # button would kill the other stack's live bot. Bot containers are launched with
        # com.docker.compose.project=<COMPOSE_PROJECT_NAME> (see DockerService.
        # _get_compose_labels); discovery now ignores containers labeled for a DIFFERENT
        # project. Unlabeled containers stay included (manual runs / legacy deploys),
        # and with COMPOSE_PROJECT_NAME unset the legacy include-all behavior applies.
        self._compose_project = os.environ.get("COMPOSE_PROJECT_NAME", "")

        # MQTT manager will be started asynchronously later

    @staticmethod
    def hummingbot_containers_filter(container):
        """Filter for Hummingbot containers based on image name pattern. An image can have several names, in any
        order; one that matches is enough."""
        try:
            image_names = container.image.tags or [str(container.image)]
            # Match: hummingbot/hummingbot:*, hummingbot-nonkyc:* (its tag is a commit), or any */hummingbot:*
            pattern = r'(.*\/)?hummingbot(-nonkyc)?:'
            return any(re.match(pattern, image_name) for image_name in image_names)
        except Exception:
            return False

    def _is_of_another_stack(self, container) -> bool:
        """See the cross-stack scoping note in __init__."""
        if not self._compose_project:
            return False  # single-stack / legacy: no scoping configured
        try:
            project = (container.labels or {}).get("com.docker.compose.project", "")
        except Exception:
            project = ""
        # Only containers explicitly labeled for ANOTHER compose project are foreign;
        # unlabeled ones (manual runs, pre-labeling deploys) remain visible.
        return bool(project) and project != self._compose_project

    @staticmethod
    def _runs_on_its_instance_folder(container) -> bool:
        """Whether the bot in the container runs on the conf folder that this installation has for the
        instance of the container's own name: the mark of a container that this API created.

        A folder of that name on the disk is no such mark. It stays behind when an exited container
        is cleaned up, and any other container can get the name later. The daemon is shared, and
        another installation can have an instance of the same name in its own bots folder. So the
        whole path on the host counts, built as DockerService._run_instance_container builds it.
        """
        bots_path = os.environ.get("BOTS_PATH", os.getcwd())
        conf_folder = os.path.abspath(os.path.join(bots_path, "bots", "instances", container.name, "conf"))
        return any(
            mount.get("Destination") == BOT_CONF_FOLDER
            and os.path.normcase(os.path.normpath(mount.get("Source") or "")) == os.path.normcase(conf_folder)
            for mount in container.attrs.get("Mounts") or []
        )

    def _is_our_container(self, container) -> bool:
        """True for the bot containers that belong to THIS stack, by their image or by their mounts.

        The mounts have to count as well: an image that is built again under the same tag leaves
        the bots that run on the old one without a tag, and a bot that runs stays in the list.
        """
        if self._is_of_another_stack(container):
            return False
        return self.hummingbot_containers_filter(container) or self._runs_on_its_instance_folder(container)

    async def get_active_containers(self):
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._sync_get_active_containers)

    def _sync_get_active_containers(self):
        return [
            container.name
            for container in self.docker_client.containers.list()
            if container.status == "running" and self._is_our_container(container)
        ]

    def _is_managed_container(self, name: str) -> bool:
        """Whether there is a container of exactly this name, running or not, that a retirement may
        stop and remove.

        That takes more than being shown in the active list: the container must run on its instance
        folder. A bot that somebody started by hand has the image too, but it is not this API's.

        Raises:
            BotNameError: the container is one of this API, but its folder is gone or cannot be looked
                at. That is not the same as no container: the name would then lead to another bot.
        """
        try:
            container = self.docker_client.containers.get(name)
        except NotFound:
            return False
        if container.name != name:
            return False  # the daemon also finds a container by its id
        if self._is_of_another_stack(container) or not self._runs_on_its_instance_folder(container):
            return False
        try:
            has_folder = stat.S_ISDIR(os.stat(DockerService.resolve_instance_dir(name)).st_mode)
        except FileNotFoundError:
            has_folder = False
        except (OSError, ValueError) as e:
            logger.error(f"Could not look at the instance folder of container '{name}': {e}")
            raise BotNameError(f"The instance folder of container '{name}' could not be checked") from e
        if not has_folder:
            raise BotNameError(
                f"Container '{name}' has no folder under bots/instances any more, its data may be archived already")
        return True

    async def resolve_bot_name(self, requested_name: str) -> str:
        """The name of the bot that a caller means: the one name of its container, its folder under
        bots/instances, its MQTT topic and its run.

        That is the requested name when this API manages a container of that name. Otherwise it is
        the only managed container whose name differs by LEGACY_CONTAINER_PREFIX. A name that is only
        known from MQTT is not a match and does not stand in the way of one: such an entry stays in
        active_bots for a while after its bot is gone.

        A bot that is being retired is returned as well. The caller has to refuse it.

        Raises:
            BotNameError: none or several match, or that cannot be told for certain.
        """
        loop = asyncio.get_running_loop()

        async def is_managed(name: str) -> bool:
            # The archive takes the folder of a bot away and the removal its container, both before
            # its retirement has ended. Until then it matches, or its name would lead to another bot.
            if self.is_bot_stopping(name):
                return True
            return await loop.run_in_executor(None, self._is_managed_container, name)

        try:
            if await is_managed(requested_name):
                return requested_name
            alternatives = [LEGACY_CONTAINER_PREFIX + requested_name]
            without_prefix = requested_name.removeprefix(LEGACY_CONTAINER_PREFIX)
            if without_prefix and without_prefix != requested_name:
                alternatives.append(without_prefix)
            matches = [name for name in alternatives if await is_managed(name)]
        except BotNameError:
            raise
        except Exception as e:
            logger.error(f"Could not look up the container of bot '{requested_name}': {e}")
            raise BotNameError(f"Docker could not be asked for the container of bot '{requested_name}'") from e

        if not matches:
            raise BotNameError(
                f"This API manages no container named '{requested_name}', "
                f"also not with the prefix '{LEGACY_CONTAINER_PREFIX}' added or removed"
            )
        if len(matches) > 1:
            raise BotNameError(f"Several containers match '{requested_name}': {', '.join(matches)}")
        return matches[0]

    def start(self):
        """Start the loop that monitors active bots."""
        # Start MQTT manager and update loop in async context
        self._update_bots_task = asyncio.create_task(self._start_async())

        # Start controller performance dump loop
        self._performance_dump_task = asyncio.create_task(self._performance_dump_loop())
        logger.info(f"Controller performance dump started ({self.performance_dump_interval}s interval)")

    async def _start_async(self):
        """Start MQTT manager and update loop asynchronously."""
        logger.info("Starting MQTT manager...")
        await self.mqtt_manager.start()

        # Then start the update loop
        await self.update_active_bots()

    async def stop(self):
        """Stop the active bots monitoring loop."""
        if self._update_bots_task:
            self._update_bots_task.cancel()
            try:
                await self._update_bots_task
            except asyncio.CancelledError:
                pass
        self._update_bots_task = None

        if self._performance_dump_task:
            self._performance_dump_task.cancel()
            try:
                await self._performance_dump_task
            except asyncio.CancelledError:
                pass
        self._performance_dump_task = None

        # Stop MQTT manager
        await self.mqtt_manager.stop()

    async def update_active_bots(self, sleep_time=1.0):
        """Monitor and update active bots list using both Docker and MQTT discovery."""
        while True:
            try:
                # Get bots from Docker containers
                docker_bots = await self.get_active_containers()

                # Get bots from MQTT messages (auto-discovered)
                mqtt_bots = self.mqtt_manager.get_discovered_bots(timeout_seconds=30)  # 30 second timeout

                # Combine both sources
                all_active_bots = set([bot for bot in docker_bots + mqtt_bots if not self.is_bot_stopping(bot)])

                # Remove bots that are no longer active. A bot that is being retired stays: its
                # container may still run, and the retirement removes it when it has exited.
                for bot_name in list(self.active_bots):
                    if bot_name not in all_active_bots and not self.is_bot_stopping(bot_name):
                        self.mqtt_manager.clear_bot_data(bot_name)
                        del self.active_bots[bot_name]

                # Add new bots
                for bot_name in all_active_bots:
                    if bot_name not in self.active_bots:
                        self.active_bots[bot_name] = {
                            "bot_name": bot_name,
                            "status": "connected",
                            "source": "docker" if bot_name in docker_bots else "mqtt",
                        }
                        # Subscribe to this specific bot's topics
                        await self.mqtt_manager.subscribe_to_bot(bot_name)

            except Exception as e:
                logger.error(f"Error in update_active_bots: {e}", exc_info=True)

            await asyncio.sleep(sleep_time)

    # Interact with a specific bot
    def _command_refusal(self, bot_name: str) -> Optional[Dict[str, Any]]:
        """The answer for a bot that takes no command now, or None when it takes one.

        A bot that is being retired is still in active_bots, but a start or a new configuration
        would undo the stop that the retirement waits for.
        """
        if bot_name not in self.active_bots:
            logger.warning(f"Bot {bot_name} not found in active bots")
            return {"success": False, "message": f"Bot {bot_name} not found"}
        if self.is_bot_stopping(bot_name):
            logger.warning(f"Bot {bot_name} is being stopped and archived, command refused")
            return {"success": False, "message": f"Bot {bot_name} is being stopped and archived"}
        return None

    async def start_bot(self, bot_name, docker_manager: DockerService, **kwargs):
        """
        Start the strategy of a bot again and wait for the answer of the bot. Only its own word is a success, and
        ``status`` and ``msg`` of that answer are passed on.

        The engine reads the script configuration from ``v2_conf``, a file in the bot's conf/scripts, and refuses a
        start without it when the strategy was stopped. That is ``conf`` if the caller names one, or else the one
        that the bot was deployed with. A ``script`` changes nothing: the configuration names it.

        The bot trades again after this, so ``docker_manager`` has to find it behind the VPN first.
        """
        refusal = self._command_refusal(bot_name)
        if refusal:
            return refusal
        problem = await asyncio.to_thread(docker_manager.why_no_strategy_may_start, bot_name)
        if problem:
            logger.warning(f"The start of bot {bot_name} was not sent: {problem}")
            return {"success": False, "message": f"Bot {bot_name} was not started. {problem}"}

        conf = kwargs.get("conf")
        if conf:
            v2_conf = conf if conf.endswith(".yml") else f"{conf}.yml"
        else:
            v2_conf = await self._deployed_script_config(bot_name)

        # Create StartCommandMessage.Request format
        data = {
            "log_level": kwargs.get("log_level"),
            "v2_conf": v2_conf,
            "is_quickstart": kwargs.get("is_quickstart", False),
            "async_backend": kwargs.get("async_backend", True),
        }

        result = await self.mqtt_manager.publish_command_with_ack(bot_name, "start", data)
        if not result.get("published"):
            return {"success": False, "message": f"The start could not be sent to bot {bot_name}"}
        answer = self._rpc_response_data(result.get("response"))
        if answer is None or answer.get("status") not in (MQTT_RPC_SUCCESS, MQTT_RPC_ERROR):
            return {
                "success": False,
                "message": f"Bot {bot_name} gave no answer that can be read. It is not known whether it started",
            }
        told = {"status": answer["status"], "msg": answer.get("msg")}
        if answer["status"] == MQTT_RPC_ERROR:
            return {"success": False, "message": f"Bot {bot_name} refused the start: {answer.get('msg')}", **told}
        return {"success": True, **told}

    async def _deployed_script_config(self, bot_name: str) -> Optional[str]:
        """The file name of the script configuration that the bot was deployed with, or None when nothing tells it."""
        config_name = None
        try:
            async with self.db_manager.get_session_context() as session:
                for run in await BotRunRepository(session).get_bot_runs(bot_name=bot_name, limit=1):
                    config_name = run.config_name
        except Exception as e:
            logger.error(f"Could not read the run of {bot_name}, looking into its folder instead: {e}")
        try:
            return deployed_script_config(config_name, DockerService.resolve_instance_dir(bot_name))
        except ValueError:
            return None  # a bot that is only known from MQTT, with a name that is no folder of this API

    async def stop_bot(self, bot_name, **kwargs):
        """
        Stop a bot.
        Maintains backward compatibility with kwargs.
        """
        refusal = self._command_refusal(bot_name)
        if refusal:
            return refusal

        # Create StopCommandMessage.Request format
        data = {
            "skip_order_cancellation": kwargs.get("skip_order_cancellation", False),
            "async_backend": kwargs.get("async_backend", True),
        }
        if data["skip_order_cancellation"]:
            await self._note_skipped_cancellation(bot_name)

        success = await self.mqtt_manager.publish_command(bot_name, "stop", data)

        # Clear performance data after stop command to immediately reflect stopped status
        if success:
            self.mqtt_manager.clear_bot_controller_reports(bot_name)

        return {"success": success}

    async def _note_skipped_cancellation(self, bot_name: str):
        """Keep that the bot is told to stop and to leave its orders on the exchange. Its stop record does not say
        that, and a retirement that comes later must not be verified.

        This comes before the command, so that an end of the API in between cannot lose it. A failed write does not
        hold the stop back: this process remembers it as well."""
        asked_at = self._utc_iso()
        self.skipped_cancellations = {**self.skipped_cancellations, bot_name: asked_at}
        try:
            async with self.db_manager.get_session_context() as session:
                await BotRunRepository(session).note_skipped_cancellation(bot_name, asked_at)
        except Exception as e:
            logger.error(f"Failed to store that {bot_name} leaves its orders on the exchange: {e}")

    async def import_strategy_for_bot(self, bot_name, strategy, **kwargs):
        """
        Import a strategy configuration for a bot.
        Maintains backward compatibility.
        """
        refusal = self._command_refusal(bot_name)
        if refusal:
            return refusal

        # Create ImportCommandMessage.Request format
        data = {"strategy": strategy}
        success = await self.mqtt_manager.publish_command(bot_name, "import_strategy", data)
        return {"success": success}

    async def configure_bot(self, bot_name, params, **kwargs):
        """
        Configure bot parameters.
        Maintains backward compatibility.
        """
        refusal = self._command_refusal(bot_name)
        if refusal:
            return refusal

        # Create ConfigCommandMessage.Request format
        data = {"params": params}
        success = await self.mqtt_manager.publish_command(bot_name, "config", data)
        return {"success": success}

    async def get_bot_history(self, bot_name, **kwargs):
        """
        Request bot trading history and wait for the response.
        Maintains backward compatibility.
        """
        if bot_name not in self.active_bots:
            logger.warning(f"Bot {bot_name} not found in active bots")
            return {"success": False, "message": f"Bot {bot_name} not found"}

        # Create HistoryCommandMessage.Request format
        data = {
            "days": kwargs.get("days", 0),
            "verbose": kwargs.get("verbose", False),
            "precision": kwargs.get("precision"),
            "async_backend": kwargs.get("async_backend", False),
        }

        # Use the new RPC method to wait for response
        timeout = kwargs.get("timeout", 30.0)  # Default 30 second timeout
        response = await self.mqtt_manager.publish_command_and_wait(bot_name, "history", data, timeout=timeout)

        if response is None:
            return {
                "success": False,
                "message": f"No response received from {bot_name} within {timeout} seconds",
                "timeout": True,
            }

        return {"success": True, "data": response}

    @staticmethod
    def determine_controller_performance(controller_reports):
        """Process controller reports and extract performance and custom_info.

        Args:
            controller_reports: Dict with controller_id as key and report dict as value.
                New format: Each report contains 'performance' and 'custom_info' keys.
                Old format: Report contains performance metrics directly (backward compatible).

        Returns:
            Dict with cleaned controller data including status, performance, and custom_info.
        """
        cleaned_data = {}
        for controller_id, report in controller_reports.items():
            try:
                # Support both new format (nested) and old format (flat)
                # New format: {"performance": {...}, "custom_info": {...}}
                # Old format: {...performance metrics directly...}
                if "performance" in report:
                    # New format with nested structure
                    performance = report.get("performance", {})
                    custom_info = report.get("custom_info", {})
                else:
                    # Old format - metrics are directly in the report
                    performance = report
                    custom_info = {}

                # Validate performance metrics are numeric (skip known non-numeric fields)
                non_numeric_fields = ("positions_summary", "close_type_counts")
                _ = sum(
                    metric for key, metric in performance.items()
                    if key not in non_numeric_fields and isinstance(metric, (int, float))
                )

                cleaned_data[controller_id] = {
                    "status": "running",
                    "performance": performance,
                    "custom_info": custom_info
                }
            except Exception as e:
                # Handle both formats in error case too
                if "performance" in report:
                    perf = report.get("performance", {})
                    info = report.get("custom_info", {})
                else:
                    perf = report
                    info = {}
                cleaned_data[controller_id] = {
                    "status": "error",
                    "error": f"Error processing controller data: {e}",
                    "performance": perf,
                    "custom_info": info
                }
        return cleaned_data

    def get_all_bots_status(self):
        """Get status information for all active bots.

        A bot that is being retired is shown as "stopping": it may still trade until it has exited.

        The status route runs in a thread, so a retirement can remove its bot at any point in here.
        That bot is left out, and the others are still shown."""
        all_bots_status = {}
        for bot in list(self.active_bots):
            status = self.get_bot_status(bot)
            entry = self.active_bots.get(bot)
            if entry is None:
                continue
            status["source"] = entry.get("source", "unknown")
            all_bots_status[bot] = status
        return all_bots_status

    def get_bot_status(self, bot_name):
        """
        Get status information for a specific bot.
        """
        if bot_name not in self.active_bots:
            return {"status": "not_found", "error": f"Bot {bot_name} not found"}

        try:
            # Check if bot is currently being stopped and archived
            if bot_name in self.stopping_bots:
                return {
                    "status": "stopping",
                    "message": "Bot is currently being stopped and archived",
                    "performance": {},
                    "error_logs": [],
                    "general_logs": [],
                    "recently_active": False,
                }

            # Get data from MQTT manager
            controller_reports = self.mqtt_manager.get_bot_controller_reports(bot_name)
            performance = self.determine_controller_performance(controller_reports)
            error_logs = self.mqtt_manager.get_bot_error_logs(bot_name)
            general_logs = self.mqtt_manager.get_bot_logs(bot_name)

            # Check if bot has sent recent messages (within last 30 seconds)
            discovered_bots = self.mqtt_manager.get_discovered_bots(timeout_seconds=30)
            recently_active = bot_name in discovered_bots

            # Determine status based on performance data and recent activity
            if len(performance) > 0 and recently_active:
                status = "running"
            elif len(performance) > 0 and not recently_active:
                status = "idle"  # Has performance data but no recent activity
            else:
                status = "stopped"

            return {
                "status": status,
                "performance": performance,
                "error_logs": error_logs,
                "general_logs": general_logs,
                "recently_active": recently_active,
            }
        except Exception as e:
            return {"status": "error", "error": str(e)}

    def set_bot_stopping(self, bot_name: str):
        """Mark a bot as currently being stopped and archived."""
        self.stopping_bots.add(bot_name)
        logger.info(f"Marked bot {bot_name} as stopping")

    def clear_bot_stopping(self, bot_name: str):
        """Clear the stopping status for a bot."""
        self.stopping_bots.discard(bot_name)
        logger.info(f"Cleared stopping status for bot {bot_name}")

    def is_bot_stopping(self, bot_name: str) -> bool:
        """Check if a bot is currently being stopped."""
        return bot_name in self.stopping_bots

    # ============================================
    # Controller Performance Snapshots
    # ============================================

    async def _performance_dump_loop(self):
        """Periodically dump controller performance to the database (default every 5 minutes)."""
        while True:
            try:
                await self.dump_controller_performance()
            except Exception as e:
                logger.error(f"Error dumping controller performance: {e}")
            finally:
                await asyncio.sleep(self.performance_dump_interval)

    async def dump_controller_performance(self):
        """Save current controller performance for all active bots to the database."""
        snapshot_timestamp = datetime.now(timezone.utc)
        saved_count = 0

        try:
            async with self.db_manager.get_session_context() as session:
                repo = ControllerPerformanceRepository(session)

                snapshots = []
                for bot_name in list(self.active_bots):
                    if self.is_bot_stopping(bot_name):
                        continue

                    controller_reports = self.mqtt_manager.get_bot_controller_reports(bot_name)
                    performance_data = self.determine_controller_performance(controller_reports)

                    for controller_id, data in performance_data.items():
                        snapshots.append({
                            "bot_name": bot_name,
                            "controller_id": controller_id,
                            "status": data.get("status", "unknown"),
                            "performance": data.get("performance", {}),
                            "custom_info": data.get("custom_info", {}),
                            "snapshot_timestamp": snapshot_timestamp,
                        })

                saved_rows = await repo.save_controller_performances(snapshots)
                saved_count = len(saved_rows)

            if saved_count > 0:
                logger.info(f"Dumped {saved_count} controller performance snapshots")
        except Exception as e:
            logger.error(f"Error saving controller performance to database: {e}")
            raise

    async def get_controller_performance_history(
        self,
        bot_name: Optional[str] = None,
        controller_id: Optional[str] = None,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        interval: str = "5m"
    ):
        """Get historical controller performance with pagination and interval sampling."""
        try:
            async with self.db_manager.get_session_context() as session:
                repo = ControllerPerformanceRepository(session)
                return await repo.get_performance_history(
                    bot_name=bot_name,
                    controller_id=controller_id,
                    limit=limit,
                    cursor=cursor,
                    start_time=start_time,
                    end_time=end_time,
                    interval=interval
                )
        except Exception as e:
            logger.error(f"Error getting controller performance history: {e}")
            return [], None, False

    async def get_latest_controller_performance_result(
        self,
        bot_name: Optional[str] = None
    ) -> Tuple[List[Dict], bool]:
        """Latest per-controller performance PLUS a degraded flag (CDX-009).

        Returns ``(snapshots, degraded)``. ``degraded`` is True ONLY when the snapshot-
        store read RAISED — the store is UNAVAILABLE, which a consumer (a dashboard panel)
        must be able to tell apart from a genuinely EMPTY result (``([], False)``). Never
        raises: a repository failure is reported as the flag, not an exception, so the HTTP
        path can surface an additive marker and stay a 200 rather than collapse to a
        breaking 5xx or an empty success indistinguishable from 'no data'."""
        try:
            async with self.db_manager.get_session_context() as session:
                repo = ControllerPerformanceRepository(session)
                return await repo.get_latest_performance(bot_name=bot_name), False
        except Exception as e:
            logger.error(f"Error getting latest controller performance: {e}")
            return [], True

    async def get_latest_controller_performance(
        self,
        bot_name: Optional[str] = None
    ) -> List[Dict]:
        """Get the most recent performance snapshot for each bot/controller.

        Backward-compatible list view: delegates to
        :meth:`get_latest_controller_performance_result` and drops the degraded flag, so
        existing callers keep their ``List[Dict]`` contract (an empty list on failure).
        The HTTP route uses the ``_result`` variant to surface CDX-009's degraded marker."""
        data, _ = await self.get_latest_controller_performance_result(bot_name=bot_name)
        return data

    # ============================================
    # Bot Run persistence
    # ============================================

    async def mark_bot_run_stopped(self, bot_name: str, final_status: Optional[Dict] = None):
        """Update a bot run status to STOPPED, capturing the final status snapshot."""
        async with self.db_manager.get_session_context() as session:
            bot_run_repo = BotRunRepository(session)
            await bot_run_repo.update_bot_run_stopped(bot_name, final_status=final_status)
            logger.info(f"Updated bot run status to STOPPED for {bot_name}")

    async def mark_bot_run_errored(self, bot_name: str, error_message: str):
        """Close out a bot run with an error state and message.

        Best-effort: a failure to record the error must never mask the original
        one, so database problems are logged and swallowed.
        """
        try:
            async with self.db_manager.get_session_context() as session:
                bot_run_repo = BotRunRepository(session)
                await bot_run_repo.update_bot_run_stopped(bot_name, error_message=error_message)
                logger.info(f"Updated bot run with error status for {bot_name}: {error_message}")
        except Exception as e:
            logger.error(f"Failed to update bot run with error: {e}")

    async def get_bot_runs(
        self,
        bot_name: Optional[str] = None,
        account_name: Optional[str] = None,
        strategy_type: Optional[str] = None,
        strategy_name: Optional[str] = None,
        run_status: Optional[str] = None,
        deployment_status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        include_final_status: bool = False,
    ) -> List[Dict]:
        """Get bot runs with optional filtering, serialized as dictionaries.

        ``final_status`` is omitted by default: the blob is ~99% of a run record's
        bytes (up to ~89 KB each) and is only meaningful on the detail endpoint.
        """
        async with self.db_manager.get_session_context() as session:
            bot_run_repo = BotRunRepository(session)
            bot_runs = await bot_run_repo.get_bot_runs(
                bot_name=bot_name,
                account_name=account_name,
                strategy_type=strategy_type,
                strategy_name=strategy_name,
                run_status=run_status,
                deployment_status=deployment_status,
                limit=limit,
                offset=offset,
            )
            return [
                self._serialize_bot_run(run, include_final_status=include_final_status)
                for run in bot_runs
            ]

    async def get_bot_run_stats(self) -> Dict[str, Any]:
        """Get statistics about bot runs."""
        async with self.db_manager.get_session_context() as session:
            bot_run_repo = BotRunRepository(session)
            return await bot_run_repo.get_bot_run_stats()

    async def get_bot_run_by_id(self, bot_run_id: int) -> Optional[Dict]:
        """Get a specific bot run by ID, serialized as a dictionary (None if not found)."""
        async with self.db_manager.get_session_context() as session:
            bot_run_repo = BotRunRepository(session)
            bot_run = await bot_run_repo.get_bot_run_by_id(bot_run_id)
            if not bot_run:
                return None
            return self._serialize_bot_run(bot_run)

    async def delete_bot_runs_for_bot(self, bot_name: str) -> int:
        """Delete every bot run recorded under a bot name, returning how many went.

        Best-effort: the caller has already deleted the archived bot's files by the time
        this runs, so a database problem must not report that deletion as a failure.
        """
        try:
            async with self.db_manager.get_session_context() as session:
                bot_run_repo = BotRunRepository(session)
                deleted = await bot_run_repo.delete_bot_runs_by_bot_name(bot_name)
                if deleted > 0:
                    logger.info(f"Deleted {deleted} bot run record(s) for '{bot_name}'")
                return deleted
        except Exception as e:
            logger.warning(f"Failed to clean bot run records for '{bot_name}': {e}")
            return 0

    async def delete_bot_run(self, bot_run_id: int) -> Optional[Dict]:
        """Delete a bot run record and its archived folder.

        Returns a dict with ``bot_name`` and ``archived_folder_deleted`` keys,
        or None if the bot run does not exist.
        """
        async with self.db_manager.get_session_context() as session:
            bot_run_repo = BotRunRepository(session)
            bot_run = await bot_run_repo.delete_bot_run(bot_run_id)

            if not bot_run:
                return None

            # Also delete the archived bot folder if it exists
            archived_dir = os.path.join('bots', 'archived', bot_run.instance_name)
            archived_deleted = False
            if os.path.isdir(archived_dir):
                try:
                    import platform
                    import subprocess
                    if platform.system() == 'Darwin':
                        # Strip macOS ACLs (Docker adds "deny delete" ACLs)
                        subprocess.run(['chmod', '-R', '-N', archived_dir], check=False)
                    shutil.rmtree(archived_dir)
                    archived_deleted = True
                    logger.info(f"Deleted archived folder: {archived_dir}")
                except Exception as e:
                    logger.warning(f"Failed to delete archived folder {archived_dir}: {e}")

            return {
                "bot_name": bot_run.bot_name,
                "archived_folder_deleted": archived_deleted,
            }

    async def create_bot_run(self, **kwargs):
        """Create a bot run record. Errors are logged and swallowed so that a
        failed tracking write never fails the caller's deployment.

        The deployment config also gets the markets of the bot's controllers. Their files can be
        edited later, and a retirement has to know where the bot really placed its orders."""
        try:
            kwargs["deployment_config"] = {
                **(kwargs.get("deployment_config") or {}), **self._markets_of_deployment(kwargs["instance_name"])}
            async with self.db_manager.get_session_context() as session:
                bot_run_repo = BotRunRepository(session)
                await bot_run_repo.create_bot_run(**kwargs)
                logger.info(f"Created bot run record for deployment {kwargs.get('instance_name')}")
        except Exception as e:
            logger.error(f"Failed to create bot run record: {e}")
            # Don't fail the deployment if bot run creation fails

    @staticmethod
    def _serialize_bot_run(run, include_final_status: bool = True) -> Dict:
        """Serialize a BotRun ORM object into a JSON-friendly dictionary.

        Set ``include_final_status=False`` to drop the (large) final status blob,
        e.g. for list responses.
        """
        serialized = {
            "id": run.id,
            "bot_name": run.bot_name,
            "instance_name": run.instance_name,
            "deployed_at": run.deployed_at.isoformat() if run.deployed_at else None,
            "stopped_at": run.stopped_at.isoformat() if run.stopped_at else None,
            "strategy_type": run.strategy_type,
            "strategy_name": run.strategy_name,
            "config_name": run.config_name,
            "account_name": run.account_name,
            "image_version": run.image_version,
            "deployment_status": run.deployment_status,
            "run_status": run.run_status,
            "deployment_config": run.deployment_config,
            "error_message": run.error_message,
            "retirement_status": getattr(run, "retirement_status", None),
            "retirement_evidence": BotsOrchestrator._safe_json_loads(
                getattr(run, "retirement_evidence", None)
            ),
        }
        if include_final_status:
            serialized["final_status"] = run.final_status
        return serialized

    @staticmethod
    def _safe_json_loads(raw: Optional[str]):
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except (TypeError, ValueError):
            return raw

    # ============================================
    # Stop & Archive orchestration
    # ============================================

    # -- Retirement evidence helpers (CDX-005) --------------------------------

    @staticmethod
    def _utc_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    async def _look_up_run(self, bot_name: str, evidence: Dict[str, Any]) -> Tuple[Optional[str], bool]:
        """The account of the bot's latest run, None without a row or a database. Adds to the evidence:

        * the markets that the bot was deployed with;
        * EARLIER_SKIP, when the bot was told before to stop and to leave its orders on the exchange. The new
          evidence is about to replace what an interrupted retirement or a plain stop has stored, and this has to
          outlast that.

        The second value says whether the stop that skipped them was seen to end the strategy."""
        try:
            async with self.db_manager.get_session_context() as session:
                run = await BotRunRepository(session).get_latest_bot_run(bot_name)
                if run is None:
                    return None, False
                deployed = self._safe_json_loads(getattr(run, "deployment_config", None))
                if isinstance(deployed, dict) and deployed.get(DEPLOYED_MARKETS):
                    evidence[DEPLOYED_MARKETS] = deployed[DEPLOYED_MARKETS]
                earlier = self._safe_json_loads(getattr(run, "retirement_evidence", None))
                if not isinstance(earlier, dict):
                    earlier = {}
                skipped_at = max(filter(None, (
                    earlier.get(EARLIER_SKIP),
                    earlier.get("skip_order_cancellation") and earlier.get("initiated_at"),
                    self.skipped_cancellations.get(bot_name),
                )), default=None)
                if skipped_at is None:
                    return run.account_name, False
                evidence[EARLIER_SKIP] = skipped_at
                return run.account_name, skipped_at < (earlier.get("strategy_stopped_at") or "")
        except Exception as e:
            logger.error(f"Failed to look up the run of {bot_name}: {e}")
            return None, False

    async def _persist_retirement_evidence(self, bot_name: str, evidence: Dict[str, Any]):
        """Progressive evidence write; never changes statuses (see repository).

        A failed write does not stop the retirement, but the retirement can no longer be verified."""
        try:
            async with self.db_manager.get_session_context() as session:
                await BotRunRepository(session).update_bot_run_retirement_evidence(bot_name, evidence)
        except Exception as e:
            logger.error(f"Failed to persist retirement evidence for {bot_name}: {e}")
            self._note_database_failure(evidence, "failed_writes", e)

    def _note_database_failure(self, evidence: Dict[str, Any], key: str, error: Exception):
        """Keep a failed read or write (``key``: failed_reads, failed_writes) in the evidence, so that
        the next write stores it and the repository does not verify the run. Only the type of the
        error: its text can contain an address. A question to the exchange is a read too."""
        evidence.setdefault(key, []).append({"at": self._utc_iso(), "error": type(error).__name__})

    def _note_docker_failure(self, evidence: Dict[str, Any], call: str, result: Any):
        """The same for a call to Docker. DockerService does not raise: it catches the exception of the
        daemon and answers with the kind of the failure."""
        if isinstance(result, dict) and result.get("success") is False:
            evidence.setdefault("failed_docker_calls", []).append(
                {"at": self._utc_iso(), "call": call, "error": result.get("error")})

    def _look_at_container(
        self, docker_manager: DockerService, bot_name: str, evidence: Dict[str, Any]
    ) -> Dict[str, Any]:
        """The state of the bot's container. When the look fails, the status is the kind of the failure."""
        result = docker_manager.get_container_status(bot_name)
        if result.get("success"):
            return result.get("state", {})
        self._note_docker_failure(evidence, "get_container_status", result)
        return {"status": result.get("error")}

    @staticmethod
    def _set_exit_aside(evidence: Dict[str, Any]):
        """Keep what was recorded about an exit, but where it no longer counts as evidence."""
        evidence["earlier_exit"] = {
            key: evidence.pop(key)
            for key in ("process_exited_at", "container_exit_code", "container_started_at", "state_flushed_at",
                        "state_flush_basis")
            if key in evidence
        }

    @staticmethod
    def _runs_since_before(started_at: Any, evidence: Dict[str, Any]) -> bool:
        """Whether the container was last started before this retirement began, so that the process that ended is
        the one that reported its stop. Docker keeps the time of the last start, by the clock of this machine.
        False when that time is not known."""
        try:
            return datetime.fromisoformat(started_at) < datetime.fromisoformat(evidence["initiated_at"])
        except (TypeError, ValueError):
            return False

    async def _exit_no_longer_holds(
        self, docker_manager: DockerService, bot_name: str, evidence: Dict[str, Any], next_step: str
    ) -> bool:
        """Look at the container once more before a step that takes something away from it for good.

        This API starts no container whose bot is being retired (routers/docker.py), but Docker itself
        does when it is asked. The exit that was seen is then the end of an earlier process and says
        nothing about the bot that may trade now. So the retirement ends like one whose container never
        exited: nothing more is touched, the run keeps its status, and the bot stays in active_bots.

        A container that is stopped, but no longer with the exit code or the time of its start that were
        recorded, ran again. It can be archived and removed, but its state counts as not flushed, so the
        run is not verified.

        Nothing is awaited between a look that finds the container stopped and the return."""
        state = self._look_at_container(docker_manager, bot_name, evidence)
        status = state.get("status")
        if status in _NOT_RUNNING:
            # A look that failed has neither of the two, and the failure is in the evidence already.
            seen = (evidence.get("container_exit_code"), evidence.get("container_started_at"))
            exit_code, started_at = state.get("exit_code", seen[0]), state.get("started_at", seen[1])
            if (exit_code, started_at) != seen:
                logger.warning(
                    f"Container {bot_name} exited with code {seen[0]!r} and shows {exit_code!r} and its last start at "
                    f"{started_at} before {next_step} — state flush unconfirmed, retirement cannot be verified"
                )
                self._set_exit_aside(evidence)
                evidence["process_exited_at"] = self._utc_iso()
                evidence["container_exit_code"] = exit_code
                evidence["container_started_at"] = started_at
            return False
        logger.error(f"Container {bot_name} is not known to be stopped any more ({status}), it is kept")
        self._set_exit_aside(evidence)
        evidence["container_kept"] = True
        evidence["failure"] = (
            f"container was not known to be stopped any more before {next_step} (status: {status}), it was kept"
        )
        await self._persist_retirement_evidence(bot_name, evidence)
        return True

    async def _harvest_purses(
        self, instance_dir: str, source_instance_name: str, bot_name: str,
        final_status: Optional[Dict] = None,
    ) -> List[dict]:
        """Harvest the instance's purse journal(s) into the derived read-model
        (hbpurseapi P3, required change #9). OBSERVATION-ONLY: this is wrapped so a
        harvest failure can NEVER block or fail the retirement — the delegate is
        already exception-safe, and this is a second belt around it. Returns the
        per-controller outcomes for the evidence trail (empty on any failure).

        ``final_status`` (the pre-stop bot status captured at Step 1) is passed through
        for the hbdash_api P3 ``source_degraded`` marker (CLA-007); it is read best-effort
        and never affects whether/what is harvested."""
        try:
            return await harvest_instance_purses(
                instance_dir,
                db_manager=self.db_manager,
                source_instance_name=source_instance_name,
                bot_name=bot_name,
                final_status=final_status,
            )
        except Exception as e:
            logger.error(f"Purse harvest failed for {bot_name} (retirement unaffected): {e}")
            return []

    async def _finalize_retirement(
        self,
        bot_name: str,
        evidence: Dict[str, Any],
        final_status: Optional[Dict] = None,
        error_message: Optional[str] = None,
        archived: bool = False,
    ):
        """Terminal retirement write — the repository computes VERIFIED /
        UNVERIFIED from the evidence itself (never from a caller flag).

        All statuses change in one transaction, with ``archived`` also the deployment
        status. A failed write is repeated once; the evidence then names the failure, so
        the run ends UNVERIFIED. If that fails too, the row keeps what the database has.

        The second attempt goes to the same row by its id. The database may have committed
        the first one although its answer was lost, and then the run is not open any more."""
        run_id = None
        for _ in range(2):
            try:
                async with self.db_manager.get_session_context() as session:
                    row = await BotRunRepository(session).finalize_bot_run_retirement(
                        bot_name, evidence, final_status=final_status, error_message=error_message,
                        archived=archived, run_id=run_id,
                    )
                    if row is not None:
                        run_id = row.id  # before the commit, which can fail
            except Exception as e:
                logger.error(f"Failed to finalize retirement for {bot_name}: {e}")
                self._note_database_failure(evidence, "failed_writes", e)
                continue
            if row is not None:
                logger.info(
                    f"Finalized retirement for {bot_name}: run_status={row.run_status}, "
                    f"retirement_status={row.retirement_status}"
                )
            else:
                logger.warning(f"No open bot run row to finalize retirement for {bot_name}")
            return

    @staticmethod
    def _rpc_response_data(response) -> Optional[Dict[str, Any]]:
        """Extract the payload from the engine's RPC reply envelope
        ``{"header": {...}, "data": {"status": <int>, "msg": <str>, ...}}``
        (engine remote_iface/mqtt.py:_wrap_response). Anything else — string,
        bare dict without the ``data`` envelope, None — is malformed and maps
        to None: an unparseable reply is never evidence (fail-closed)."""
        if isinstance(response, dict):
            data = response.get("data")
            if isinstance(data, dict):
                return data
        return None

    async def _ask_status(self, bot_id: str, timeouts: RetirementTimeouts) -> Optional[Dict[str, Any]]:
        """The payload of the bot's status reply. None for silence and for a reply that cannot be read."""
        result = await self.mqtt_manager.publish_command_with_ack(
            bot_id,
            "status",
            {"async_backend": True},
            timeout=max(timeouts.poll_interval, 5.0),
        )
        return self._rpc_response_data(result.get("response")) if result.get("published") else None

    @staticmethod
    def _no_strategy_runs(status: Dict[str, Any]) -> bool:
        """True when the bot says so. Silence, other errors and malformed replies never mean this."""
        return (
            status.get("status") == MQTT_RPC_ERROR
            and _NO_STRATEGY_RUNNING in str(status.get("msg", "")).lower()
        )

    async def _await_strategy_quiescence(
        self, bot_id: str, before: Optional[Dict[str, Any]], evidence: Dict[str, Any], timeouts: RetirementTimeouts
    ):
        """Bounded poll of the bot's status RPC until the bot reports its shutdown as complete.

        Two different things are recorded:

        * ``strategy_stopped_at``: the bot says that no strategy runs. The engine clears the
          strategy in the middle of its shutdown, before leftover orders are cancelled and the
          records are written. So the retirement can go on, but nothing is proven.
        * ``quiescence_confirmed_at``: the engine's stop record says that the shutdown is complete,
          and it is the record of this stop and not of another run. ``before`` is the bot's
          status from before the stop, which tells the two apart. The first record after the stop
          then settles the run: one with another run id is of a run that began meanwhile.

        What went wrong during the shutdown is kept as ``stop_problems``, and the run is then not
        verified. That is also kept when the stop is not complete in time: a step that failed can be
        the reason.

        A bot of an older build sends no stop record. Its text ends the wait, the retirement goes
        on, and the evidence says why it is not verified. On timeout the stage stays unconfirmed.
        """
        strategy_ran = before is not None and before.get("status") == MQTT_RPC_SUCCESS
        if before is not None and not strategy_ran and not self._no_strategy_runs(before):
            before = None  # an error that says nothing about the run

        record = None  # the last one of the run that reported first
        deadline = time.monotonic() + timeouts.quiescence_timeout
        while True:
            status = await self._ask_status(bot_id, timeouts)
            latest = stop_record(status)
            if status is not None and self._no_strategy_runs(status):
                evidence.setdefault("strategy_stopped_at", self._utc_iso())
                if latest is None and record is None:
                    evidence["quiescence_basis"] = (
                        "the strategy has stopped, but this build of the bot sends no record of a completed stop"
                    )
                    logger.warning(f"Bot {bot_id} sends no stop record — retirement cannot be verified")
                    return
            same_run = latest is not None and (record is None or latest[RUN_ID] == record[RUN_ID])
            if same_run:
                record = latest
                # Only the numbers: the texts of the errors can contain an address. The bot's log has them.
                evidence["stop_record"] = {
                    STOP_COMPLETE: record[STOP_COMPLETE],
                    RUN_ID: record[RUN_ID],
                    CANCEL_FAILURES: number_of(record, CANCEL_FAILURES),
                    IN_FLIGHT_ORDERS: number_of(record, IN_FLIGHT_ORDERS),
                }
            complete = latest is not None and latest[STOP_COMPLETE] is True
            of_this_stop = record is not None and is_of_the_stop(record, before, strategy_ran)
            if complete and same_run and of_this_stop:
                evidence["quiescence_confirmed_at"] = self._utc_iso()
                evidence.setdefault("strategy_stopped_at", evidence["quiescence_confirmed_at"])
                evidence["quiescence_basis"] = "the bot's stop record says that the stop is complete"
            elif time.monotonic() >= deadline:
                evidence["quiescence_basis"] = (
                    "the complete stop that the bot reports is not known to be the one of this run"
                    if complete else "timeout"
                )
                logger.warning(
                    f"Bot {bot_id} did not report the end of this stop within "
                    f"{timeouts.quiescence_timeout}s — retirement cannot be verified"
                )
            else:
                await asyncio.sleep(timeouts.poll_interval)
                continue

            problems = stop_problems(record) if of_this_stop else []
            if problems:
                evidence["stop_problems"] = problems
                logger.warning(
                    f"The stop of bot {bot_id} was not clean ({'; '.join(problems)}) — "
                    f"retirement cannot be verified"
                )
            return

    @staticmethod
    def _controllers_of_script(instance_dir: str) -> set:
        """The controller files that the bot was deployed with, by the script config in its folder.

        Raises OpenOrdersNotAskable when there is none or it cannot be read."""
        folder = os.path.join(instance_dir, "conf", "scripts")
        scripts = [name for name in os.listdir(folder) if name.endswith(".yml")] if os.path.isdir(folder) else []
        if not scripts:
            raise OpenOrdersNotAskable("The bot has no script config that names its controllers")
        named = set()
        for name in scripts:
            try:
                with open(os.path.join(folder, name), encoding="utf-8") as file:
                    named.update(yaml.safe_load(file).get("controllers_config") or [])
            except (OSError, ValueError, TypeError, AttributeError, yaml.YAMLError) as e:
                raise OpenOrdersNotAskable(
                    f"The script config '{name}' does not tell the bot's controllers ({type(e).__name__})") from e
        return named

    @staticmethod
    def _check_keys_of_bot(account_name: str, connector_name: str, instance_dir: str):
        """Raises OpenOrdersNotAskable unless the bot has the same keys as the account has now.

        A deployment gives the bot a copy of the account's encrypted file, and new keys replace only the account's.
        With those the API could see another account of the exchange than the bot. The two files are only compared:
        nothing in them is decrypted, stored or logged."""
        keys = os.path.join("connectors", f"{connector_name}.yml")
        bots_folder = os.path.dirname(os.path.dirname(instance_dir))
        try:
            same = filecmp.cmp(os.path.join(instance_dir, "conf", keys),
                               os.path.join(bots_folder, "credentials", account_name, keys), shallow=False)
        except OSError as e:
            raise OpenOrdersNotAskable(
                f"The keys of '{connector_name}' could not be compared with those of the bot ({type(e).__name__})") from e
        if not same:
            raise OpenOrdersNotAskable(
                f"The keys of '{connector_name}' in the account '{account_name}' are not those of the bot any more")

    @classmethod
    def _markets_of_controllers(cls, instance_dir: str) -> set:
        """The connector name and the pair of each controller, as the files in the bot's folder have them now.

        Raises OpenOrdersNotAskable unless every controller of the bot has a file that names both."""
        folder = os.path.join(instance_dir, "conf", "controllers")
        files = sorted(os.listdir(folder)) if os.path.isdir(folder) else []
        markets = set()
        for name in files:
            if not name.endswith(".yml"):
                continue
            try:
                with open(os.path.join(folder, name), encoding="utf-8") as file:
                    config = yaml.safe_load(file)
                market = (config["connector_name"], config["trading_pair"])
                if not all(isinstance(name_of_it, str) for name_of_it in market):
                    raise TypeError("not a text")
                markets.add(market)
            except (OSError, ValueError, TypeError, KeyError, yaml.YAMLError) as e:
                raise OpenOrdersNotAskable(
                    f"The controller file '{name}' names no connector and pair ({type(e).__name__})") from e
        if not markets:
            raise OpenOrdersNotAskable("The bot has no controller file that names a pair")
        missing = sorted(cls._controllers_of_script(instance_dir) - set(files))
        if missing:
            raise OpenOrdersNotAskable(f"The bot's script names controller files that are not there: {', '.join(missing)}")
        return markets

    def _markets_of_deployment(self, instance_name: str) -> Dict[str, Any]:
        """What the run keeps of the markets that its bot starts with. Nothing for a bot whose files do not tell them:
        its orders can never be confirmed. Whatever fails here, the bot runs already and must not lose its record."""
        try:
            markets = self._markets_of_controllers(os.path.join("bots", "instances", instance_name))
        except Exception as e:
            logger.warning(f"The open orders of {instance_name} can never be confirmed: {e}")
            return {}
        return {DEPLOYED_MARKETS: [list(market) for market in sorted(markets)]}

    async def _connector_of_account(self, account_name: str, connector_name: str) -> Any:
        """The API's own connector. One that could not be loaded when the API started, because the exchange or the VPN
        was not there yet, is loaded now, if the account has credentials for it. None if there is none to load."""
        if not self.connector_service:
            return None
        connector = self.connector_service.get_account_connectors(account_name).get(connector_name)
        if connector is None and connector_name in self.connector_service.list_available_credentials(account_name):
            # Not cancelled when it takes too long: half a connector would stay behind. The next question waits for it.
            connector = await asyncio.wait_for(
                asyncio.shield(self.connector_service.get_trading_connector(account_name, connector_name)),
                _EXCHANGE_ANSWER_TIMEOUT)
        return connector

    async def _markets_of_bot(
        self, account_name: str, instance_dir: str, deployed: Optional[List[List[str]]]
    ) -> List[Tuple[Any, str, str]]:
        """The API's own connector, its name and the pair, for each market of the bot's controllers.

        ``deployed`` are the markets that the run was deployed with. A controller file can be edited after that,
        through this API too, and the bot has its orders where it was deployed to.

        Raises OpenOrdersNotAskable unless these are the markets of the files too, and all can be asked for."""
        markets = self._markets_of_controllers(instance_dir)
        if not deployed:
            raise OpenOrdersNotAskable("The run does not say which markets the bot was deployed with")
        if {tuple(market) for market in deployed} != markets:
            raise OpenOrdersNotAskable("The controller files name other markets than those that the bot was deployed with")

        connectors = {}
        for connector_name in sorted({connector_name for connector_name, _ in markets}):
            connectors[connector_name] = await self._connector_of_account(account_name, connector_name)
            if connectors[connector_name] is None:
                raise OpenOrdersNotAskable(
                    f"This API has no connector '{connector_name}' for the account '{account_name}'")
        return [(connectors[connector_name], connector_name, pair) for connector_name, pair in sorted(markets)]

    async def _open_orders_of_bot(self, account_name: str, instance_dir: str, evidence: Dict[str, Any]) -> int:
        """How many orders with the client id prefix of a bot the exchange shows as open, on the pairs that
        the bot was deployed with. It is only asked, nothing is cancelled. Raises when it cannot be asked or
        gives no answer that can be read; never zero instead."""
        count = 0
        for connector, connector_name, pair in await self._markets_of_bot(
                account_name, instance_dir, evidence.get(DEPLOYED_MARKETS)):
            client_ids = await open_orders_on_exchange(
                connector, connector_name, pair, answer_timeout=_EXCHANGE_ANSWER_TIMEOUT)
            self._check_keys_of_bot(account_name, connector_name, instance_dir)
            prefix = connector.client_order_id_prefix
            count += sum(client_id is not None and client_id.startswith(prefix) for client_id in client_ids)
        return count

    async def _await_zero_open_orders(
        self, account_name: Optional[str], instance_dir: str, evidence: Dict[str, Any], timeouts: RetirementTimeouts
    ):
        """Bounded poll of the exchange, through the API's own connector, for zero open orders of the bot.

        The API's order table is not asked: a bot writes its orders elsewhere. On timeout the last count
        is recorded and the stage stays unconfirmed. A question that fails is repeated, but it stays in
        the evidence, and the run is then not verified. One that cannot be asked at all is not repeated.
        """
        if not account_name:
            evidence["zero_open_orders_basis"] = "no_bot_run_row"
            return

        deadline = time.monotonic() + timeouts.zero_open_orders_timeout
        remaining = None
        while True:
            try:
                remaining = await self._open_orders_of_bot(account_name, instance_dir, evidence)
            except OpenOrdersNotAskable as e:
                logger.warning(f"The exchange cannot be asked for open orders of account {account_name}: {e}")
                evidence["zero_open_orders_basis"] = f"the exchange cannot be asked: {e}"
                return
            except Exception as e:
                logger.warning(f"The exchange gave no answer about open orders of account {account_name}: {type(e).__name__}")
                self._note_database_failure(evidence, "failed_reads", e)
            if remaining == 0:
                evidence["zero_open_orders_confirmed_at"] = self._utc_iso()
                evidence["zero_open_orders_basis"] = "the exchange shows no open order of the bot"
                return

            if time.monotonic() >= deadline:
                evidence["open_orders_remaining"] = remaining
                evidence["zero_open_orders_basis"] = "timeout" if remaining is not None else "no answer from the exchange"
                return
            await asyncio.sleep(timeouts.poll_interval)

    async def stop_and_archive_bot(
        self,
        bot_name: str,
        skip_order_cancellation: bool,
        archive_locally: bool,
        s3_bucket: Optional[str],
        docker_manager: DockerService,
        bot_archiver: BotArchiver,
        retirement_timeouts: Optional[RetirementTimeouts] = None,
        requested_as: Optional[str] = None,
    ):
        """Stop a bot and archive its data via the acknowledged-retirement
        state machine (CDX-005 / CDX-M03).

        This is the background-task body for ``stop-and-archive-bot``. It is
        FastAPI-agnostic and can be invoked/tested directly.

        Each stage persists evidence gathered from CONFIRMED data only — the
        bot's own validated RPC replies (stop accepted; the engine's record that
        the stop of this run is complete), the open orders that the exchange
        shows, and Docker container state. That no strategy runs is no proof of a
        complete stop: the engine clears the strategy in the middle of it. MQTT
        publish success is never evidence. Where confirmation is impossible
        (silent bot, a bot of an older build, timeout, dirty exit) the stage
        stays unconfirmed and the run finalizes UNVERIFIED — never fabricated,
        never defaulted to verified. The same holds for a stop that is complete
        but not clean, and for one with ``skip_order_cancellation``, also when
        that was asked by a plain stop or an interrupted attempt before. Archival
        proceeds regardless; only the VERIFIED marker is withheld. The container
        is removed only after the archive was read back; when that fails, the
        container and the folder stay. The bot_runs row is flipped to STOPPED
        or ERROR only after the container has actually exited — never before
        the stop is even requested (the old code wrote STOPPED first). Until
        then a failure is stored in the evidence, the run status stays, and the
        bot stays in active_bots: it may still trade. The same holds when the
        container does not stay stopped until it is archived and removed.

        The name is resolved once (see resolve_bot_name), and every step below
        uses the result. The route has done that to answer its caller: it passes
        the result as ``bot_name`` and the name it was given as ``requested_as``.
        A second look could find another bot. Without ``requested_as`` the name is
        resolved here, and one that cannot be resolved ends the retirement with
        an error in the log, before anything is touched.
        """
        if requested_as is None:
            requested_as = bot_name
            try:
                bot_name = await self.resolve_bot_name(requested_as)
            except BotNameError as e:
                logger.error(f"Stop-and-archive for {requested_as} refused, nothing was touched: {e}")
                return
        if self.is_bot_stopping(bot_name):
            logger.error(f"Stop-and-archive for {bot_name} refused: it is already being stopped and archived")
            return

        evidence: Dict[str, Any] = {
            "initiated_at": self._utc_iso(),
            "requested_name": requested_as,
            "container_name": bot_name,
            "skip_order_cancellation": bool(skip_order_cancellation),
        }
        try:
            logger.info(f"Starting background stop-and-archive for {bot_name}")

            # Step 1: Capture bot final status before stopping (while bot is still running)
            logger.info(f"Capturing final status for {bot_name}")
            final_status = None
            try:
                final_status = self.get_bot_status(bot_name)
                logger.info(f"Captured final status for {bot_name}: {final_status}")
            except Exception as e:
                logger.warning(f"Failed to capture final status for {bot_name}: {e}")

            # Mark the bot as stopping. Nothing is awaited between the check above
            # and this, so a second request for the same bot is always refused.
            self.set_bot_stopping(bot_name)

            timeouts = retirement_timeouts or RetirementTimeouts.from_env()
            account_name, skipped_stop_ended = await self._look_up_run(bot_name, evidence)
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 2: Request the stop, waiting for the bot's OWN response —
            # publish success is not an acknowledgement.
            if bot_name not in self.active_bots:
                logger.error(
                    f"Bot {bot_name} not found in active bots — cannot request stop"
                )
                evidence["failure"] = "bot not in active bots at stop time"
                await self._persist_retirement_evidence(bot_name, evidence)
                return

            # What the bot reports before the stop tells the record of this stop from an older one.
            status_before = await self._ask_status(bot_name, timeouts)
            if (skipped_stop_ended and status_before is not None and status_before.get("status") == MQTT_RPC_SUCCESS
                    and stop_record(status_before) is None):
                # The stop that left the orders open had ended the strategy, and now one trades that nobody has told
                # to stop. So this is another run. Without the first of the two that stop may still be on its way.
                evidence.pop(EARLIER_SKIP, None)

            logger.info(f"Stopping bot trading process for {bot_name}")

            async def _on_stop_published():
                # Persist "stop requested" at the TRUE stage boundary — the
                # moment the broker accepts the publish — not after the (up to
                # stop_ack_timeout) wait for the bot's reply: a crash during
                # that wait must not lose the fact the stop was sent.
                evidence["stop_requested_at"] = self._utc_iso()
                if not skip_order_cancellation:
                    evidence["cancellation_requested_at"] = evidence["stop_requested_at"]
                await self._persist_retirement_evidence(bot_name, evidence)

            stop_result = await self.mqtt_manager.publish_command_with_ack(
                bot_name,
                "stop",
                {"skip_order_cancellation": skip_order_cancellation, "async_backend": True},
                timeout=timeouts.stop_ack_timeout,
                on_published=_on_stop_published,
            )

            if not stop_result.get("published"):
                # The stop request never reached the broker: the bot may still be
                # trading. Leave the run row untouched (fail-closed) and do NOT
                # touch the container.
                logger.error(f"Failed to publish stop command for {bot_name}")
                evidence["failure"] = "stop command could not be published to the broker"
                await self._persist_retirement_evidence(bot_name, evidence)
                return

            # Defensive: an MQTT implementation that never ran the callback
            # still leaves a correct trail (published implies requested).
            if evidence.get("stop_requested_at") is None:
                evidence["stop_requested_at"] = self._utc_iso()
                if not skip_order_cancellation:
                    evidence["cancellation_requested_at"] = evidence["stop_requested_at"]
            # Clear performance data after the stop request so status reflects it.
            self.mqtt_manager.clear_bot_controller_reports(bot_name)

            stop_data = self._rpc_response_data(stop_result.get("response"))
            if stop_data is not None and stop_data.get("status") == MQTT_RPC_SUCCESS:
                # The bot's own SUCCESS reply: the stop command was received
                # and accepted. With async_backend this proves acceptance, not
                # completion — completion is confirmed by the quiescence stage
                # below. Error, malformed or absent replies are never acks.
                evidence["stop_ack_at"] = self._utc_iso()
                evidence["stop_ack"] = str(stop_result["response"])[:500]
            else:
                logger.warning(
                    f"No valid stop acknowledgement from {bot_name} "
                    f"(reply: {str(stop_result.get('response'))[:200]!r}) — "
                    f"retirement cannot be verified"
                )
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 3: The bot itself must report that its stop is complete. That no
            # strategy runs is recorded too, but it only means that the bot places
            # no new orders: the rest of the shutdown comes after it.
            await self._await_strategy_quiescence(bot_name, status_before, evidence, timeouts)
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 4: Zero open orders + final-fill drain (bounded polling
            # replaces the old fixed 15 s sleep). Only meaningful once the
            # strategy has stopped: until then the bot may still be trading,
            # so a momentary zero proves nothing.
            instance_dir = os.path.join('bots', 'instances', bot_name)
            if evidence.get("strategy_stopped_at"):
                await self._await_zero_open_orders(account_name, instance_dir, evidence, timeouts)
                if evidence.get("zero_open_orders_confirmed_at"):
                    await asyncio.sleep(timeouts.fill_drain_seconds)
                    try:
                        remaining = await self._open_orders_of_bot(account_name, instance_dir, evidence)
                    except Exception as e:
                        self._note_database_failure(evidence, "failed_reads", e)
                        remaining = None
                    if remaining == 0:
                        evidence["fills_drained_at"] = self._utc_iso()
                    else:
                        evidence["orders_active_after_drain"] = remaining
                        logger.warning(
                            f"Active orders reappeared (or were unreadable) during the fill drain "
                            f"for {bot_name}: {remaining!r} — retirement cannot be verified"
                        )
            else:
                evidence["zero_open_orders_basis"] = "quiescence_unconfirmed"
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 5: Stop the container with monitoring
            max_retries = 10
            retry_interval = 2
            container_stopped = False
            exit_code = None

            for i in range(max_retries):
                logger.info(f"Attempting to stop container {bot_name} (attempt {i+1}/{max_retries})")
                # In a thread: the bot has a minute to end, and the API must not stand still that long.
                stopped = await asyncio.to_thread(docker_manager.stop_container, bot_name)
                self._note_docker_failure(evidence, "stop_container", stopped)

                # Check if container is already stopped
                state = self._look_at_container(docker_manager, bot_name, evidence)
                if state.get("status") == "exited":
                    container_stopped = True
                    exit_code = state.get("exit_code")
                    logger.info(f"Container {bot_name} is already stopped (exit code {exit_code!r})")
                    break

                await asyncio.sleep(retry_interval)

            if not container_stopped:
                # The bot process may still be alive; leave the run row untouched
                # (fail-closed) rather than recording a stop that did not happen.
                logger.error(f"Failed to stop container {bot_name} after {max_retries} attempts")
                evidence["failure"] = f"container did not exit after {max_retries} stop attempts"
                await self._persist_retirement_evidence(bot_name, evidence)
                return

            evidence["process_exited_at"] = self._utc_iso()
            evidence["container_exit_code"] = exit_code
            evidence["container_started_at"] = state.get("started_at")
            same_process = self._runs_since_before(state.get("started_at"), evidence)
            if exit_code == 0 and evidence.get("quiescence_confirmed_at") and same_process:
                # State flush/checkpoint evidence requires BOTH: the engine's
                # record that the stop is complete (which runs the durable-state
                # shutdown — executor store, markets-recorder stop; the ladder
                # controller additionally write-throughs its state ledger on
                # every mutation) AND a clean exit of that same process
                # afterwards, not of one that Docker has started since. Exit
                # code 0 ALONE is never flush evidence — a container can exit 0
                # without ever running that path. A booking that failed is one
                # of the stop_problems, which leave the run unverified.
                evidence["state_flushed_at"] = self._utc_iso()
                evidence["state_flush_basis"] = "quiescence_confirmed+clean_exit"
            else:
                logger.warning(
                    f"Container {bot_name} exited with code {exit_code!r} "
                    f"(quiescence confirmed: {bool(evidence.get('quiescence_confirmed_at'))}, "
                    f"not started again since: {same_process}) — "
                    f"state flush unconfirmed, retirement cannot be verified"
                )
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 5.5 (hbpurseapi P3, required change #9): harvest the purse
            # journal(s) into the DERIVED read-model. This MUST run BEFORE Step 6 —
            # both ways to archive delete the instance dir, so a harvest after it
            # would find nothing. The container has already
            # exited here (process_exited_at set above), so the on-disk purse is
            # final. Harvesting is OBSERVATION-ONLY: it never blocks or fails the
            # retirement, and it runs whether the retirement will verify or not (the
            # archive runs regardless, so the inception history must be captured
            # regardless). The harvest and the archive get the same instance_dir.
            purse_outcomes = await self._harvest_purses(
                instance_dir, source_instance_name=bot_name, bot_name=bot_name,
                final_status=final_status,
            )
            if purse_outcomes:
                evidence["purse_snapshots"] = purse_outcomes
                await self._persist_retirement_evidence(bot_name, evidence)

            # Step 6: Archive the bot data, unless the container was started again since
            # its exit: the archive would take the folder away from a bot that runs.
            if await self._exit_no_longer_holds(docker_manager, bot_name, evidence, "the archive"):
                return
            logger.info(f"Archiving bot data from {instance_dir}")

            def still_the_same_exit():
                """The archiver calls this when the archive is complete, right before the folder goes. An
                upload takes long, and what a bot has written meanwhile would be lost with the folder."""
                look = self._look_at_container(docker_manager, bot_name, evidence)
                started_at = evidence.get("container_started_at")
                if look.get("status") not in _NOT_RUNNING or look.get("started_at", started_at) != started_at:
                    raise ArchiveError("The container is not known to have stayed stopped while its folder was archived")

            try:
                # The archiver returns only after it has read the archive back. That reads every
                # file several times, so it runs in a thread.
                if archive_locally:
                    archive = await asyncio.to_thread(
                        bot_archiver.archive_locally, bot_name, instance_dir, before_delete=still_the_same_exit)
                else:
                    archive = await asyncio.to_thread(
                        bot_archiver.archive_and_upload, bot_name, instance_dir, bucket_name=s3_bucket,
                        before_delete=still_the_same_exit)
                evidence["archive"] = archive
                evidence["archived_at"] = self._utc_iso()
                logger.info(f"Successfully archived bot data for {bot_name}")
            except Exception as e:
                logger.error(f"Archive failed, container {bot_name} is kept: {str(e)}")
                evidence["archive_error"] = str(e)[:500]
                # The reason can be that the bot runs again. Then the run is not over.
                if await self._exit_no_longer_holds(docker_manager, bot_name, evidence, "the end of the archive"):
                    return
                # The container's own log exists nowhere else, so without an archive
                # the container stays. It has exited: the run is over, but not archived.
                evidence["container_kept"] = True
                await self._finalize_retirement(
                    bot_name,
                    evidence,
                    final_status=final_status,
                    error_message=f"Archive failed, the container was kept: {evidence['archive_error']}",
                )
                return
            # Archive evidence must survive a crash during container removal —
            # persist BEFORE the next destructive stage, not at finalization.
            await self._persist_retirement_evidence(bot_name, evidence)

            # Step 7: Remove the container
            logging.info(f"Removing container {bot_name}")
            remove_response = docker_manager.remove_container(bot_name, force=False)

            if not remove_response.get("success"):
                self._note_docker_failure(evidence, "remove_container", remove_response)
                # Docker refuses this for a container that runs, and force would kill the bot in it.
                if await self._exit_no_longer_holds(docker_manager, bot_name, evidence, "its removal"):
                    return
                # If graceful remove fails, try force remove
                logging.warning("Graceful container removal failed, attempting force removal")
                remove_response = docker_manager.remove_container(bot_name, force=True)

            if remove_response.get("success"):
                logging.info(f"Successfully completed stop-and-archive for bot {bot_name}")

                # Step 8: Finalize retirement: STOPPED + VERIFIED/UNVERIFIED from
                # the evidence, and the deployment status ARCHIVED.
                await self._finalize_retirement(bot_name, evidence, final_status=final_status, archived=True)
            else:
                logging.error(f"Failed to remove container {bot_name}")
                await self._finalize_retirement(
                    bot_name,
                    evidence,
                    final_status=final_status,
                    error_message="Failed to remove container during archive process",
                )

        except Exception as e:
            logging.error(f"Error in background stop-and-archive for {bot_name}: {str(e)}")
            if evidence.get("process_exited_at"):
                # Terminal error: the run is over but nothing more can be confirmed —
                # finalize as ERROR / UNVERIFIED with the evidence gathered so far.
                await self._finalize_retirement(bot_name, evidence, error_message=str(e))
            else:
                # The bot may still be alive: leave the run status untouched
                # (fail-closed). The run stays UNVERIFIED, the evidence says why.
                evidence["failure"] = f"retirement aborted by an error: {str(e)[:500]}"
                await self._persist_retirement_evidence(bot_name, evidence)
        finally:
            # Always clear the stopping status when the background task completes
            self.clear_bot_stopping(bot_name)
            logger.info(f"Cleared stopping status for bot {bot_name}")

            # Remove bot from active_bots and clear all MQTT data, but only after its
            # container was seen to have exited. Otherwise the owner would lose sight of
            # a bot that may still trade; update_active_bots removes it once it is gone.
            if evidence.get("process_exited_at") and bot_name in self.active_bots:
                self.mqtt_manager.clear_bot_data(bot_name)
                del self.active_bots[bot_name]
                logger.info(f"Removed bot {bot_name} from active_bots and cleared MQTT data")
