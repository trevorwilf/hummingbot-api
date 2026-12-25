import asyncio
import logging
import os
import re
import secrets
import shutil
import socket
import threading
import time
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import docker
import yaml
from docker.errors import DockerException, NotFound
from docker.models.containers import RUN_CREATE_KWARGS
from docker.types import LogConfig
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import RequestException

from config import runs_on_the_nas, settings
from models import V2ControllerDeployment
from services.resume_service import (
    ResumeAbortReason,
    ResumeError,
    guard_target_available,
    resolve_deploy_target,
    seed_resume_state,
    stage_controller_config,
)
from models.bot_orchestration import validate_safe_config_name
from services.gateway_service import GatewayService
from utils.bot_archiver import ArchiveError, BotArchiver
from utils.file_system import fs_util
from utils.gateway_certs import ensure_gateway_certs, gateway_certs_dir

# Create module-specific logger
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Per-instance deploy serialisation (CDX-001)
# ---------------------------------------------------------------------------
#
# Two concurrent deploys of the SAME instance name must not interleave their
# create/stage/seed/promote steps. Exclusive creation alone already makes the
# race safe (the loser's promote fails and it cleans up its own staging dir),
# but serialising makes the outcome deterministic — exactly one deploy proceeds
# and the other is refused DEST_EXISTS having done no work — instead of two
# deploys building full instances so one can be thrown away.
#
# Registry rather than one global lock: deploys of DIFFERENT names are
# independent and must stay concurrent. Refcounted so the registry cannot grow
# without bound on a long-lived API; every mutation below happens between
# awaits, which is atomic under a single event loop.
_deploy_locks: Dict[str, asyncio.Lock] = {}
_deploy_lock_users: Dict[str, int] = {}

# How many times to re-roll a staging suffix on the (vanishingly unlikely)
# chance the random name already exists.
_STAGING_NAME_ATTEMPTS = 5

# The only form of DOCKER_BOT_NETWORK_MODE: the network of one container, by its name or id.
_VPN_NETWORK_MODE = re.compile(r"container:[A-Za-z0-9][A-Za-z0-9_.-]*")

# What Docker says of a container in which no bot runs.
_STOPPED = ("created", "exited", "dead", "removing")

# How many seconds a bot has to end after it was told to, before Docker kills it. Docker's own 10 seconds are too few to
# cancel the orders and to write the records.
BOT_STOP_TIMEOUT = 60

# docker-py knows the stop timeout of a new container in its low-level create_container() only. containers.create() hands
# the arguments of this list on to it as they are, and refuses every other one as unknown.
if "stop_timeout" not in RUN_CREATE_KWARGS:
    RUN_CREATE_KWARGS.append("stop_timeout")


def _last_start(container) -> Optional[str]:
    """When the container was started last, as Docker writes it. Docker keeps this after the exit."""
    return (container.attrs.get("State") or {}).get("StartedAt")


def _image_repository(image: str) -> str:
    """The repository of an image name as it is written, without tag and digest.

    A registry in front counts, also Docker Hub's: ``docker.io/r.example/bot`` is an image of Docker Hub and
    ``r.example/bot`` one of the registry r.example.
    """
    folder, slash, name = image.split("@")[0].rpartition("/")
    return folder + slash + name.rsplit(":", 1)[0]


def _full_repository(image: str) -> str:
    """The same repository as Docker completes it: the registry first, also when the name leaves Docker Hub's out.

    What is in front of the first slash is a registry when it has a dot or a port, or is ``localhost``. So ``x``,
    ``docker.io/x`` and ``index.docker.io/library/x`` are one repository, and ``docker.io/r.example/x`` and
    ``r.example/x`` are two.
    """
    repository = _image_repository(image)
    registry, slash, name = repository.partition("/")
    if not slash or not ("." in registry or ":" in registry or registry == "localhost"):
        registry, name = "docker.io", repository
    if registry in ("docker.io", "index.docker.io"):
        registry, name = "docker.io", name if "/" in name else f"library/{name}"
    return f"{registry}/{name}"


# ---------------------------------------------------------------------------
# No-replace promote (CDX-R01)
# ---------------------------------------------------------------------------
#
# Windows ``os.rename`` is natively no-replace: MoveFileW without
# MOVEFILE_REPLACE_EXISTING fails when the destination exists at all. POSIX
# ``rename(2)`` is NOT — SUSv4 says that if the destination is an existing EMPTY
# directory it "shall be removed" and the source renamed onto it. An
# ``exists()``-then-``rename()`` promote therefore has a real window on the
# production platform: a target that appears after the check is silently
# absorbed rather than refused (CDX-R01).
#
# ``_rename`` is a seam so the POSIX branch — the production-Linux code path —
# can be exercised from a Windows dev box against a model of rename(2)'s
# documented directory semantics. Production always binds it to ``os.rename``.
_NATIVE_NOREPLACE_RENAME = os.name == "nt"
_rename = os.rename


def _rename_noreplace(src: str, dst: str) -> None:
    """Rename ``src`` onto ``dst``, never replacing an existing ``dst``.

    The promote primitive. Atomic (so an instance directory is never observable
    half-built) AND exclusive (so a target that appeared while this attempt was
    staging is refused, never merged into or absorbed).

    On POSIX the exclusivity comes from ``os.mkdir``, not from a preceding
    existence check: mkdir is itself the atomic no-replace primitive — it either
    creates ``dst``, giving this attempt exclusive ownership of the name, or
    raises ``FileExistsError``. There is no check-then-act window, which is
    exactly what a bare ``rename`` over an empty directory would exploit. Once
    the reservation is held, the only directory the rename can replace is our
    own empty one.

    Raises:
        FileExistsError: ``dst`` already exists. Nothing was moved or removed.
    """
    if _NATIVE_NOREPLACE_RENAME:
        _rename(src, dst)
        return
    os.mkdir(dst)  # atomic reservation — FileExistsError if the name is taken
    try:
        _rename(src, dst)
    except OSError:
        # Release the reservation so this name is not blocked by our own
        # leftover. ``os.rmdir`` refuses a non-empty directory, so this can
        # never destroy data: anything that landed inside is left for a human.
        try:
            os.rmdir(dst)
        except OSError as rm_exc:
            logger.error("Could not release promote reservation '%s': %s", dst, rm_exc)
        raise


# ---------------------------------------------------------------------------
# CLA-M02 — the bots/ path coupling
# ---------------------------------------------------------------------------
#
# Two code paths address the SAME bots tree through two different names, and
# nothing ever checked they agree:
#
#   * the copy-forward hook writes through a CWD-RELATIVE ``bots/`` — inside the
#     API container that is ``/hummingbot-api/bots`` (its WORKDIR);
#   * ``_run_instance_container`` builds the bot containers' bind-mount SOURCES
#     from ``$BOTS_PATH`` — a HOST path (``os.path.join(bots_path, instance_dir,
#     ...)``), because the daemon resolves mount sources on the host, not in our
#     namespace.
#
# The deployment is only correct because the compose file happens to bind
# ``${BOTS_PATH}/bots`` at ``/hummingbot-api/bots``. That is an undocumented
# invariant: break it and the hook seeds a data/ directory that the bot it was
# seeded for can never read — the bot starts clean and re-seeds from the wallet,
# which is a money event, and nothing logs a word.
#
# So: prove it at deploy time by asking the daemon what THIS container's mounts
# actually are.
_HOOK_BOTS_ROOT = "bots"  # the hook's write root, relative to CWD


def _self_container_id() -> Optional[str]:
    """This container's id/name, or None if it cannot be determined.

    Docker sets the container hostname to the short container id unless compose
    overrides it; ``HOSTNAME`` is the documented escape hatch for the override
    case. Outside a container this returns the host's name, which simply will
    not resolve as a container — handled by the caller as "unavailable".
    """
    try:
        return os.environ.get("HOSTNAME") or socket.gethostname() or None
    except OSError:
        return None


def _inspect_self_mounts(client) -> Optional[list]:
    """This API container's mount table, or ``None`` if self-inspection is
    genuinely unavailable.

    ``None`` means "we could not determine our own mounts" — NOT "we have none".
    An empty list is a real answer (a container with no bind mounts) and is
    returned as ``[]``, because that answer proves a mismatch.

    The distinction is the whole safety argument for CLA-M02, so the
    unavailable set is closed and enumerated here rather than being whatever a
    bare ``except Exception`` happens to swallow:

    * no client, or no determinable container id — not running under Docker;
    * ``NotFound`` — our id is not a container the daemon knows (dev/test, or
      the API running on the host);
    * ``DockerException`` / ``requests`` ``ConnectionError`` — daemon
      unreachable or API error, so we know nothing;
    * a payload that is not the shape the Docker SDK documents (``attrs`` dict,
      ``Mounts`` list of dicts) — we are not talking to a real daemon (this is
      what a ``MagicMock`` client in the test suite looks like). A real daemon
      always returns the documented shape, so a real MISMATCH can never arrive
      disguised as a malformed payload.

    Note what is deliberately NOT caught: everything after this function
    returns. Comparing the paths happens in the caller, outside any handler, so
    no bug in the comparison — and no genuine mismatch — can be laundered into
    "unavailable".
    """
    if client is None:
        return None
    container_id = _self_container_id()
    if not container_id:
        return None
    try:
        attrs = client.containers.get(container_id).attrs
    except NotFound:
        return None
    except (DockerException, RequestsConnectionError):
        return None
    if not isinstance(attrs, dict):
        return None
    mounts = attrs.get("Mounts")
    if not isinstance(mounts, list):
        return None
    if not all(isinstance(m, dict) for m in mounts):
        return None
    return mounts


def _mount_remainder(destination: str, target: str) -> Optional[str]:
    """The path of ``target`` relative to ``destination``, or ``None`` when
    ``destination`` does not contain ``target``.

    ``os.path.relpath`` rather than a string prefix test, because a prefix test
    reads ``/hummingbot-api/bots-backup`` as containing ``/hummingbot-api/bots``
    and would then compute a host path out of two unrelated mounts. A
    non-containing destination yields a remainder that escapes upward (or, on
    Windows, a different drive), and both are rejected here.
    """
    dest_n = os.path.normpath(destination)
    target_n = os.path.normpath(target)
    if dest_n == target_n:
        return ""
    try:
        rel = os.path.relpath(target_n, dest_n)
    except ValueError:
        return None  # different drives (Windows) — cannot contain
    if rel == os.curdir:
        return ""
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return None
    return rel


def _host_source_for(mounts: list, container_path: str) -> Optional[str]:
    """The HOST directory backing ``container_path``, per this container's mount
    table — or ``None`` if no mount backs it (the path lives in the container's
    own writable layer).

    Matches the LONGEST covering mount rather than requiring an exact
    destination: binding the parent (``/hummingbot-api``) backs
    ``/hummingbot-api/bots`` just as validly as binding it directly, and calling
    that "unmounted" would be a false alarm that aborts a correct deployment.
    """
    best_depth = -1
    best_host = None
    for mount in mounts:
        dest = mount.get("Destination")
        source = mount.get("Source")
        if not isinstance(dest, str) or not isinstance(source, str) or not dest:
            continue
        remainder = _mount_remainder(dest, container_path)
        if remainder is None:
            continue
        depth = len(os.path.normpath(dest).split(os.sep))
        if depth > best_depth:
            best_depth = depth
            best_host = os.path.join(source, remainder) if remainder else source
    return best_host


@asynccontextmanager
async def _instance_deploy_lock(instance_name: str):
    """Serialise deploys targeting ``instance_name`` (held create→promote)."""
    lock = _deploy_locks.setdefault(instance_name, asyncio.Lock())
    _deploy_lock_users[instance_name] = _deploy_lock_users.get(instance_name, 0) + 1
    try:
        async with lock:
            yield
    finally:
        _deploy_lock_users[instance_name] -= 1
        if _deploy_lock_users[instance_name] <= 0:
            _deploy_lock_users.pop(instance_name, None)
            _deploy_locks.pop(instance_name, None)


class DockerService:
    # Class-level configuration for cleanup
    PULL_STATUS_MAX_AGE_SECONDS = 3600  # Keep status for 1 hour
    PULL_STATUS_MAX_ENTRIES = 100  # Maximum number of entries to keep
    CLEANUP_INTERVAL_SECONDS = 300  # Run cleanup every 5 minutes

    def __init__(self, db_manager=None):
        self.SOURCE_PATH = os.getcwd()
        # AsyncDatabaseManager (optional) — used by the copy-forward resume hook
        # for bot_runs lineage/guard queries. Deploys with resume off never touch it.
        self.db_manager = db_manager
        self._pull_status: Dict[str, Dict] = {}
        self._cleanup_thread = None
        self._stop_cleanup = threading.Event()

        try:
            self.client = docker.from_env()
            # Start background cleanup thread
            self._start_cleanup_thread()
        except DockerException as e:
            logger.error(f"It was not possible to connect to Docker. Please make sure Docker is running. Error: {e}")

    @staticmethod
    def _get_bot_network_mode() -> str:
        """The setting DOCKER_BOT_NETWORK_MODE: 'container:' and the name or id of the VPN container.

        There is no default and no other form. All traffic of a bot goes through the VPN tunnel, so
        without a VPN container there is no network a bot could start in.

        Raises:
            ResumeError: ``VPN_NOT_READY``, mapped to 409.
        """
        network_mode = os.environ.get("DOCKER_BOT_NETWORK_MODE", "")
        if not _VPN_NETWORK_MODE.fullmatch(network_mode):
            raise ResumeError(
                ResumeAbortReason.VPN_NOT_READY,
                f"The setting DOCKER_BOT_NETWORK_MODE {'has another form' if network_mode else 'is not set'}. It must "
                f"be 'container:' followed by the name or id of the VPN container. No bot starts without the VPN.",
            )
        return network_mode

    def _ready_vpn_container(self, expected_id: Optional[str] = None):
        """The container that DOCKER_BOT_NETWORK_MODE names. It runs and, if it has a health check, is healthy.
        The API itself is in its network (API-4.1).

        Every other answer of Docker is a refusal, and so is no answer or one that cannot be read. With
        ``expected_id``, so is another container than that one.

        Raises:
            ResumeError: ``VPN_NOT_READY``, mapped to 409.
        """
        name = self._get_bot_network_mode().split(":", 1)[1]

        def refusal(reason: str) -> ResumeError:
            return ResumeError(
                ResumeAbortReason.VPN_NOT_READY,
                f"The VPN container '{name}' (setting DOCKER_BOT_NETWORK_MODE) {reason}. No bot starts without the VPN.",
            )

        try:
            vpn = self.client.containers.get(name)
            state = vpn.attrs["State"]
            status = state["Status"]
            health = state["Health"]["Status"] if state.get("Health") is not None else "none"
            check = ((vpn.attrs.get("Config") or {}).get("Healthcheck") or {}).get("Test") or ["NONE"]
            if not vpn.id:
                raise ValueError("the container has no id")
        except NotFound as e:
            raise refusal("does not exist") from e
        except Exception as e:
            # The daemon's own string goes to the log only (see _failure).
            logger.error(f"Could not check the VPN container '{name}': {e!r}")
            raise refusal("could not be checked with Docker") from e
        if status != "running":
            raise refusal(f"does not run (status: {status})")
        # "none" is an answer only for a container without a health check. With one it means that nobody knows.
        if health != "healthy" and not (health == "none" and check[0] == "NONE"):
            raise refusal(f"is not healthy (health: {health})")
        if expected_id is not None and vpn.id != expected_id:
            raise refusal("was replaced meanwhile")
        problem = self._why_the_api_is_not_in_the_network_of(vpn)
        if problem is not None:
            raise refusal(f"is not known to be the one in whose network the API itself is: {problem}")
        return vpn

    def _why_the_api_is_not_in_the_network_of(self, vpn) -> Optional[str]:
        """``None`` if this API's own container is in the network of the container ``vpn``, compared by id.

        The API is behind the VPN by being in the network of the VPN container. So this is what tells that container
        from any other one that runs, which a wrong setting could name.
        """
        own_name = _self_container_id()
        if not own_name:
            return "the API does not know which container is its own"
        try:
            own = self.client.containers.get(own_name)
            if own.id == vpn.id:
                # A process in the network of another container has the host name of that one.
                return (f"the name '{own_name}', by which the API looks for its own container, leads to this container "
                        f"itself. Set the variable HOSTNAME of the API to the name of its own container")
            network_mode = own.attrs["HostConfig"]["NetworkMode"]
        except NotFound:
            return f"the API's own container was not found, Docker has none with the name or id '{own_name}'"
        except Exception as e:
            logger.error(f"Could not check the API's own container '{own_name}': {e!r}")
            return "the API's own container could not be checked with Docker"
        if not isinstance(network_mode, str) or not network_mode.startswith("container:"):
            return f"the API's own container '{own_name}' is not in the network of another container"
        joined = network_mode.split(":", 1)[1]
        try:
            # Docker keeps the id or the name with which the container was created.
            if joined == vpn.id or self.client.containers.get(joined).id == vpn.id:
                return None
        except NotFound:
            return f"the API's own container '{own_name}' is in the network of a container that does not exist any more"
        except Exception as e:
            logger.error(f"Could not check container '{joined}', in whose network the API is: {e!r}")
            return "the container in whose network the API is could not be checked with Docker"
        return f"the API's own container '{own_name}' is in the network of another container"

    def _find_bot_image(self, requested: Optional[str]) -> str:
        """The image for a new bot: the requested one, or else the one of the setting DOCKER_BOT_IMAGE.

        Only an image of the setting's repository has the owner's connector, so another one is refused.
        It must be on the machine already: a bot's image is never pulled.

        Raises:
            ResumeError: ``BOT_IMAGE_REFUSED``, mapped to 409.
        """
        def refusal(message: str) -> ResumeError:
            return ResumeError(ResumeAbortReason.BOT_IMAGE_REFUSED, f"{message} Nothing was deployed.")

        setting = os.environ.get("DOCKER_BOT_IMAGE", "").strip()
        repository = _image_repository(setting)
        if not repository:
            raise refusal("The setting DOCKER_BOT_IMAGE names no image, and there is no other default.")
        image = requested or setting
        # The whole repository name counts. As a mere beginning it would also allow 'name-of-somebody-else:1'.
        if _image_repository(image) != repository:
            raise refusal(f"Image '{image}' is not from '{repository}', the repository of the setting DOCKER_BOT_IMAGE.")
        try:
            self.client.images.get(image)
        except NotFound as e:
            raise refusal(f"Image '{image}' is not on this machine, and it is never pulled.") from e
        except Exception as e:
            logger.error(f"Could not look for the bot image '{image}': {e!r}")
            raise refusal(f"Docker could not be asked for image '{image}'.") from e
        return image

    @staticmethod
    def _is_bot_image(image: str) -> bool:
        """Whether ``image`` is of the repository of the setting DOCKER_BOT_IMAGE, however Docker lets one write it."""
        setting = os.environ.get("DOCKER_BOT_IMAGE", "").strip()
        return bool(setting) and _full_repository(image) == _full_repository(setting)

    def check_bot_start(self, requested_image: Optional[str]) -> str:
        """The image for a new bot, when the VPN container is ready. Only asks Docker; nothing is written or started.

        Raises:
            ResumeError: ``VPN_NOT_READY`` or ``BOT_IMAGE_REFUSED``, mapped to 409.
        """
        self._ready_vpn_container()
        return self._find_bot_image(requested_image)

    @staticmethod
    def _get_compose_labels(instance_name: str) -> dict:
        """Return Docker labels that graft the bot into the Compose project.

        This makes spawned bots appear in `docker compose ps`, Dozzle,
        and enables autoheal restart monitoring.
        """
        project = os.environ.get("COMPOSE_PROJECT_NAME", "")
        service = os.environ.get("COMPOSE_SERVICE_PREFIX", "hummingbot-bot")
        labels = {"autoheal": "true"}
        if project:
            labels.update({
                "com.docker.compose.project": project,
                "com.docker.compose.service": f"{service}-{instance_name}",
                "com.docker.compose.container-number": "1",
                "com.docker.compose.oneoff": "False",
            })
        return labels

    @staticmethod
    def _failure(message: str, error: str = "docker_error") -> Dict:
        """A failure a route can turn into a status code, without the daemon's internals.

        docker-py's exception strings carry the socket URL and the negotiated API version
        ("404 Client Error for http+docker://localhost/v1.55/containers/x/json: Not Found
        ..."), so returning str(e) as the response body both published how this API talks
        to its daemon and, because these routes returned it with a 200, let a caller that
        checks the status code -- the normal way to detect failure -- read a container
        that was never stopped as one that was. The raw error goes to the log; the caller
        gets the kind of failure, which routers/docker.py maps to a status code.
        """
        return {"success": False, "error": error, "message": message}

    def get_active_containers(self, name_filter: str = None):
        try:
            all_containers = self.client.containers.list(filters={"status": "running"})
            if name_filter:
                containers_info = [
                    {
                        "id": container.id,
                        "name": container.name,
                        "status": container.status,
                        "image": container.image.tags[0] if container.image.tags else container.image.id[:12]
                    }
                    for container in all_containers if name_filter.lower() in container.name.lower()
                ]
            else:
                containers_info = [
                    {
                        "id": container.id,
                        "name": container.name,
                        "status": container.status,
                        "image": container.image.tags[0] if container.image.tags else container.image.id[:12]
                    }
                    for container in all_containers
                ]
            return containers_info
        except DockerException as e:
            logger.error(f"Error listing active containers: {e}")
            return self._failure("Could not list running containers")

    def get_available_images(self):
        try:
            images = self.client.images.list()
            return {"images": images}
        except DockerException as e:
            logger.error(f"Error listing images: {e}")
            return self._failure("Could not list Docker images")

    def pull_image(self, image_name):
        try:
            return self.client.images.pull(image_name)
        except DockerException as e:
            return str(e)

    def pull_image_sync(self, image_name):
        """Synchronous pull operation for background tasks"""
        try:
            result = self.client.images.pull(image_name)
            return {"success": True, "image": image_name, "result": str(result)}
        except DockerException as e:
            return {"success": False, "error": str(e)}

    def get_exited_containers(self, name_filter: str = None):
        try:
            all_containers = self.client.containers.list(filters={"status": "exited"}, all=True)
            if name_filter:
                containers_info = [
                    {
                        "id": container.id,
                        "name": container.name,
                        "status": container.status,
                        "image": container.image.tags[0] if container.image.tags else container.image.id[:12]
                    }
                    for container in all_containers if name_filter.lower() in container.name.lower()
                ]
            else:
                containers_info = [
                    {
                        "id": container.id,
                        "name": container.name,
                        "status": container.status,
                        "image": container.image.tags[0] if container.image.tags else container.image.id[:12]
                    }
                    for container in all_containers
                ]
            return containers_info
        except DockerException as e:
            logger.error(f"Error listing exited containers: {e}")
            return self._failure("Could not list exited containers")

    def clean_exited_containers(self):
        """Archive and remove this API's own exited bot containers.

        Not `containers.prune()`: that removes every exited container on the daemon,
        and this daemon is shared with other projects' containers. A container is ours
        to remove only if it owns a `bots/instances/<name>` directory -- the same
        ownership marker `routers.docker.remove_container` checks. On the NAS Gateway
        is never removed, also not when an old folder has its name.

        Such a folder also means that the bot is not archived yet: an archive takes the
        folder away. So it is archived first, locally, and read back. When that fails, the
        container and the folder stay, and the answer names them.

        The folder goes last. When Docker does not remove the container, both stay and the
        archive is taken back, so the next cleanup finds everything as this one did.
        """
        try:
            exited = self.client.containers.list(filters={"status": "exited"}, all=True)
            removed, kept = [], []
            for container in exited:
                if container.name == GatewayService.GATEWAY_CONTAINER_NAME and runs_on_the_nas(settings.security):
                    continue
                try:
                    instance_dir = self.resolve_instance_dir(container.name)
                except ValueError:
                    continue
                if os.path.isdir(instance_dir):
                    try:
                        BotArchiver().archive_locally(
                            container.name, instance_dir,
                            before_delete=partial(self._remove_archived, container, _last_start(container)))
                    except DockerException:
                        raise  # the archive was fine, the daemon was not
                    except Exception as e:
                        logger.error(f"Archive failed, container {container.name} is kept: {e}")
                        kept.append(container.name)
                        continue
                    removed.append(container.name)
            message = f"Removed {len(removed)} exited bot container(s): {removed}."
            if kept:
                return self._failure(f"{message} Kept, because the archive failed: {kept}.", error="archive_failed")
            return {"success": True, "message": message}
        except DockerException as e:
            logger.error(f"Error removing exited bot containers: {e}")
            return self._failure("Could not remove exited containers")

    @staticmethod
    def _remove_archived(container, started_at):
        """Remove a container whose folder has just been archived, before that folder is deleted. ``started_at`` is
        its last start from before the archive. Docker refuses to remove it while it runs; one that ran meanwhile
        and has ended again can have written what the archive does not hold."""
        container.reload()
        if _last_start(container) != started_at:
            raise ArchiveError("The container was started while its folder was being archived")
        container.remove()

    def is_docker_running(self):
        try:
            self.client.ping()
            return True
        except DockerException:
            return False

    def stop_container(self, container_name):
        """Stop a running container.

        Reports failure in-band rather than raising: stop-and-archive calls this in a
        retry loop and decides whether it worked by reading the container's status
        afterwards, so an exception here would abort a workflow that is designed to
        tolerate a stop that did not take.

        The timeout also holds for a bot that was created without one. docker-py adds it to its own
        read timeout, so the answer is waited for longer than the bot has, and still not forever. No
        answer until then is a failure like any other. This can block for minutes: call it in a thread.
        """
        try:
            container = self.client.containers.get(container_name)
            container.stop(timeout=BOT_STOP_TIMEOUT)
            return {"success": True, "message": f"Container {container_name} stopped."}
        except NotFound:
            return self._failure(f"No such container: {container_name}", error="not_found")
        except (DockerException, RequestException) as e:
            logger.error(f"Error stopping container {container_name}: {e}")
            return self._failure(f"Could not stop container '{container_name}'")

    def _container_named(self, container_name):
        """The container that has this name. Docker answers to an id as well, also to the beginning of one, and would
        then give Gateway or a container of the stack for an old folder whose name happens to look like that.

        Raises:
            NotFound: no container has this name.
        """
        container = self.client.containers.get(container_name)
        if container.name != container_name:
            raise NotFound(f"'{container_name}' is no name, but the id of container '{container.name}'")
        return container

    def stop_for_removal(self, container_name):
        """Stop the container of exactly this name, before its folder is archived and deleted.

        Success means that it was seen stopped: a bot that still runs would trade on without its folder, and what it
        writes after the archive would be lost. The answer then has the time of its last start, for ``remove_container``.
        """
        try:
            container = self._container_named(container_name)
            if container.status not in _STOPPED:
                container.stop(timeout=BOT_STOP_TIMEOUT)
                container.reload()
            if container.status not in _STOPPED:
                logger.error(f"Container {container_name} did not stop, its status is {container.status}")
                return self._failure(f"Container '{container_name}' did not stop")
            return {"success": True, "message": f"Container {container_name} is stopped.",
                    "started_at": _last_start(container)}
        except NotFound:
            return self._failure(f"No such container: {container_name}", error="not_found")
        except (DockerException, RequestException) as e:
            logger.error(f"Error stopping container {container_name}: {e}")
            return self._failure(f"Could not stop container '{container_name}'")

    def start_container(self, container_name):
        """Start a stopped bot again, only behind the VPN like a new one.

        A container keeps the network it was created with. A bot from before that rule, or one whose VPN
        container was replaced since, is refused and has to be deployed again. So is a bot that was created with
        the *name* of the VPN container: Docker looks a name up during the start, and it can belong to another
        container by then, which nobody has checked.
        """
        try:
            container = self._container_named(container_name)
            vpn = self._ready_vpn_container()
            network_mode = (container.attrs.get("HostConfig") or {}).get("NetworkMode")
            if network_mode != f"container:{vpn.id}":
                already_runs = (container.attrs.get("State") or {}).get("Status") == "running"
                if already_runs and network_mode == f"container:{vpn.name}":
                    # It trades, so nobody must be told to deploy it a second time. Docker is not asked to start it
                    # either: if it has stopped since, that would be a start by name.
                    return {"success": True, "message": f"Container {container_name} runs already."}
                return self._failure(
                    f"Bot '{container_name}' was not created with the id of the present VPN container as its network, "
                    f"so it was not started. Deploy it again.", error="outside_vpn")
            container.start()
            return {"success": True, "message": f"Container {container_name} started."}
        except ResumeError as e:
            return self._failure(e.message, error="outside_vpn")
        except NotFound:
            return self._failure(f"No such container: {container_name}", error="not_found")
        except DockerException as e:
            logger.error(f"Error starting container {container_name}: {e}")
            return self._failure(f"Could not start container '{container_name}'")

    def why_no_strategy_may_start(self, container_name) -> Optional[str]:
        """``None`` if the bot in this container is behind the VPN like a new one, or else the reason why it is not known
        to be. Only asks Docker.

        A start command makes a bot trade again whose container never stopped, so neither the check of a new container
        nor that of ``start_container`` has seen it (API-4.1). A container that runs keeps the network that it came up
        in. So one that was created with the *name* of the VPN container is taken as well, as in ``start_container``.
        """
        try:
            vpn = self._ready_vpn_container()
            container = self._container_named(container_name)
            network_mode = (container.attrs.get("HostConfig") or {}).get("NetworkMode")
        except ResumeError as e:
            return e.message
        except NotFound:
            return f"Docker has no container '{container_name}', so it is not known whether the bot is behind the VPN."
        except Exception as e:
            logger.error(f"Could not read the network of container '{container_name}': {e!r}")
            return f"Docker could not be asked for the network of container '{container_name}'."
        if network_mode in (f"container:{vpn.id}", f"container:{vpn.name}"):
            return None
        return f"Container '{container_name}' is not in the network of the VPN container. Deploy the bot again."

    def get_container_status(self, container_name):
        """Get the status of a container"""
        try:
            container = self.client.containers.get(container_name)
            # NB: attrs["State"] is a dict — getattr() on it always
            # returned None, which made exit codes unobservable.
            state = container.attrs.get("State") or {}
            return {
                "success": True,
                "state": {
                    "status": container.status,
                    "running": container.status == "running",
                    "exit_code": state.get("ExitCode"),
                    # The last start. Docker keeps it after the exit, so it tells one process from the next.
                    "started_at": state.get("StartedAt"),
                }
            }
        except NotFound:
            return self._failure(f"No such container: {container_name}", error="not_found")
        except DockerException as e:
            logger.error(f"Error reading status of container {container_name}: {e}")
            return self._failure(f"Could not read the status of container '{container_name}'")

    def remove_container(self, container_name, force=True, started_at=None):
        """Remove the container of exactly this name.

        With ``started_at``, its last start from before its folder was archived, a container that was started since
        is kept: it can have written what the archive does not hold.
        """
        try:
            container = self._container_named(container_name)
            if started_at is not None and _last_start(container) != started_at:
                return self._failure(f"Container '{container_name}' was started while its folder was being archived, "
                                     f"it is kept", error="archive_failed")
            container.remove(force=force)
            return {"success": True, "message": f"Container {container_name} removed successfully."}
        except NotFound:
            return self._failure(f"No such container: {container_name}", error="not_found")
        except DockerException as e:
            logger.error(f"Error removing container {container_name}: {e}")
            return self._failure(f"Could not remove container '{container_name}'")

    @staticmethod
    def _ensure_contained(path: str, base_dir: str, label: str):
        """
        Defense in depth: verify that `path` stays inside `base_dir` after resolving symlinks and
        traversal sequences. Raises ValueError if it escapes the allowed base directory.
        """
        resolved_base = os.path.realpath(base_dir)
        resolved_path = os.path.realpath(path)
        if os.path.commonpath([resolved_base, resolved_path]) != resolved_base:
            raise ValueError(f"Invalid {label}: '{path}' resolves outside of '{base_dir}'.")
        return resolved_path

    def _check_bots_path_coupling(self) -> Optional[dict]:
        """Prove the hook's write root and the bot containers' mount source are
        the same directory (CLA-M02).

        The two paths are computed exactly as the code that uses them computes
        them — ``os.path.abspath("bots")`` is what the hook writes through, and
        ``abspath(join($BOTS_PATH, "bots"))`` is the root of every mount source
        ``_run_instance_container`` builds — so this checks the real coupling,
        not a restatement of it.

        Returns:
            A structured warning dict when the coupling could not be verified,
            or ``None`` when it was verified to hold.

        Raises:
            ResumeError: ``BOTS_PATH_MISCONFIGURED``, mapped to 409. Raised only
                on PROOF: a successful self-inspection whose answer disagrees.
                Unverifiable is not proof — outside a container there is nothing
                to disagree with, and aborting there would brick every dev and
                test deploy over assertion machinery for a mount that does not
                exist. Proven danger fails closed; unknown warns loudly.
        """
        bots_path = os.environ.get("BOTS_PATH", self.SOURCE_PATH)
        mount_root = os.path.abspath(os.path.join(bots_path, "bots"))
        write_root = os.path.abspath(_HOOK_BOTS_ROOT)

        mounts = _inspect_self_mounts(self.client)
        if mounts is None:
            message = (
                f"Could not verify the bots/ path coupling: this process could "
                f"not inspect its own container mounts. The resume hook writes "
                f"through '{write_root}' while bot containers will bind-mount "
                f"host path '{mount_root}' — if those are not the same "
                f"directory, a resumed bot silently starts with an empty data/ "
                f"and re-seeds from the wallet. Unverified, not refused."
            )
            logger.warning(message, extra={"event": "bots_path_coupling_unverified"})
            return {
                "code": "BOTS_PATH_COUPLING_UNVERIFIED",
                "message": message,
                "hook_write_root": write_root,
                "bot_mount_root": mount_root,
            }

        # Everything below is outside the unavailable handler on purpose: once
        # the daemon has answered, any disagreement is a finding, not a doubt.
        actual_mount_root = _host_source_for(mounts, write_root)
        if actual_mount_root is None:
            raise ResumeError(
                ResumeAbortReason.BOTS_PATH_MISCONFIGURED,
                f"The resume hook's write root '{write_root}' is not backed by "
                f"any bind mount of this API container, so it lives in the "
                f"container's own writable layer — but bot containers bind-mount "
                f"host path '{mount_root}' (from BOTS_PATH='{bots_path}'). "
                f"Nothing written by the hook could ever be read by the bot. "
                f"Refusing to deploy.",
            )
        if os.path.normpath(actual_mount_root) != os.path.normpath(mount_root):
            raise ResumeError(
                ResumeAbortReason.BOTS_PATH_MISCONFIGURED,
                f"bots/ path coupling violated: the resume hook writes through "
                f"'{write_root}', which this container mounts from host path "
                f"'{actual_mount_root}' — but bot containers would bind-mount "
                f"host path '{mount_root}' (from BOTS_PATH='{bots_path}'). Those "
                f"are different directories: a resumed bot would start with an "
                f"empty data/ and re-seed from the wallet. Refusing to deploy. "
                f"Set BOTS_PATH so that BOTS_PATH + '/bots' == "
                f"'{actual_mount_root}', or fix the bind mount.",
            )
        logger.debug(
            "bots/ path coupling verified: hook write root '%s' and bot mount "
            "root '%s' are the same host directory.", write_root, mount_root,
        )
        return None

    def _create_staging_dir(self, instance_name: str) -> str:
        """Create the exclusive staging sibling this attempt builds the instance in.

        The instance is assembled at ``<target>.staging-<random>`` and promoted
        onto the target with a single rename once it is complete (CDX-001). Two
        properties matter:

        * ``exist_ok=False`` — the directory is ours only if WE created it, which
          is what makes it safe for the failure path to delete it.
        * a sibling of the target, so the promote is a same-filesystem rename
          (atomic) rather than a copy; and the ``.`` in the name can never
          collide with a real instance name (the model's SAFE_NAME_PATTERN
          allows no dots), nor be mistaken for lineage by ``latest`` resolution.
        """
        for _ in range(_STAGING_NAME_ATTEMPTS):
            staging_name = f"{instance_name}.staging-{secrets.token_hex(4)}"
            staging_dir = os.path.join("bots", "instances", staging_name)
            self._ensure_contained(staging_dir, os.path.join("bots", "instances"), "staging_dir")
            try:
                os.makedirs(staging_dir, exist_ok=False)
            except FileExistsError:
                continue
            # The root is exclusively ours from here. If building it out fails,
            # remove it right here: the caller's cleanup only arms once this
            # returns, so an exception escaping now would leak a
            # <target>.staging-* tree per failed attempt (CDX-R03).
            try:
                os.makedirs(os.path.join(staging_dir, "data"))
                os.makedirs(os.path.join(staging_dir, "logs"))
            except BaseException:
                self._remove_staging_dir(staging_dir)
                raise
            return staging_dir
        raise ResumeError(
            ResumeAbortReason.DEST_EXISTS,
            f"Could not create a unique staging directory for '{instance_name}' "
            f"after {_STAGING_NAME_ATTEMPTS} attempts.",
        )

    @staticmethod
    def _promote_staging(staging_dir: str, instance_dir: str) -> None:
        """Publish the fully-built staging dir at its final path, atomically.

        The rename is atomic between siblings, so an instance directory is never
        observable half-built: it appears complete or not at all. It is also
        no-replace (:func:`_rename_noreplace`), so a target that appeared while
        this attempt was staging is refused rather than merged into.

        There is deliberately NO ``exists()`` pre-check here. A check-then-rename
        is not an exclusive promote on POSIX — ``rename(2)`` completes over an
        empty destination directory that appeared in the window, which is the
        CDX-R01 defect. The primitive is the gate; correctness must not rest on
        an assumption about which other code paths can create the target.
        """
        try:
            _rename_noreplace(staging_dir, instance_dir)
        except FileExistsError as exc:
            raise ResumeError(
                ResumeAbortReason.DEST_EXISTS,
                f"Target instance directory '{instance_dir}' appeared while this "
                f"deploy was staging — refusing to overwrite it.",
            ) from exc
        except OSError as exc:
            # POSIX refuses a non-empty destination with ENOTEMPTY/EEXIST; any
            # other OSError that leaves a target behind is the same refusal.
            if os.path.exists(instance_dir):
                raise ResumeError(
                    ResumeAbortReason.DEST_EXISTS,
                    f"Target instance directory '{instance_dir}' appeared while "
                    f"this deploy was staging — refusing to overwrite it "
                    f"({exc}).",
                ) from exc
            raise

    @staticmethod
    def _remove_staging_dir(staging_dir: str) -> None:
        """Drop this attempt's staging dir. Safe by construction: the only path
        passed here is one ``_create_staging_dir`` exclusively created."""
        try:
            if os.path.exists(staging_dir):
                shutil.rmtree(staging_dir)
                logger.info("Removed staging dir '%s' after a failed deploy.", staging_dir)
        except OSError as exc:
            logger.error("Could not remove staging dir '%s': %s", staging_dir, exc)

    @classmethod
    def resolve_instance_dir(cls, instance_name: str) -> str:
        """
        Resolve the `bots/instances` directory that belongs to `instance_name`.

        Bot containers are named after their instance verbatim, so this directory is also what
        identifies a container as one this API created. Raises ValueError if the name escapes
        `bots/instances`.
        """
        instances_base = os.path.join("bots", "instances")
        instance_dir = os.path.join(instances_base, instance_name)
        cls._ensure_contained(instance_dir, instances_base, "instance_name")
        return instance_dir

    async def create_hummingbot_instance(self, config: V2ControllerDeployment):
        bots_path = os.environ.get('BOTS_PATH', self.SOURCE_PATH)  # Default to 'SOURCE_PATH' if BOTS_PATH is not set
        instance_name = config.instance_name

        # The one resolver, shared with preview_resume (CDX-R02): if preview and
        # deploy each joined the path themselves they could drift, and preview's
        # whole job is to grade the path deploy will actually build.
        instance_dir = str(resolve_deploy_target("bots", instance_name))
        # Defense in depth: ensure the resolved paths stay within their allowed base directories
        # before any filesystem mutation (makedirs/copytree) takes place.
        self._ensure_contained(instance_dir, os.path.join("bots", "instances"), "instance_name")
        source_credentials_dir = os.path.join("bots", 'credentials', config.credentials_profile)
        self._ensure_contained(source_credentials_dir, os.path.join("bots", "credentials"), "credentials_profile")

        # API-3.1 — also before any filesystem mutation: without the VPN and its image there is no bot to
        # stage. The image is written back, so the run is recorded with the one that was really used.
        config.image = self.check_bot_start(config.image)

        # CLA-M02 — before ANY filesystem mutation: a proven-broken coupling
        # means everything staged below would be written somewhere the bot
        # cannot read it, so there is nothing to gain by building it first.
        # After the check above, which finds out when the API takes the VPN
        # container for its own: the mounts read here would be of that one.
        coupling_warning = self._check_bots_path_coupling()

        # CDX-001 — exclusive creation, staged build, atomic promote. Held across
        # the whole window so a concurrent deploy of this name cannot slip
        # between the existence check and the promote.
        async with _instance_deploy_lock(instance_name):
            # An existing target instance dir is never reused and never deleted:
            # its data/ may be the operator's only copy of a live ledger. This
            # runs for EVERY deploy, resume or not — the old code reused the
            # directory (and, on a failed resume, deleted it).
            guard_target_available(instance_dir)

            staging_dir = self._create_staging_dir(instance_name)
            try:
                gateway_certs_host_dir, resume_manifest = await self._stage_instance(
                    config, staging_dir, instance_name, source_credentials_dir
                )
                # Asked again: a resume can take long, and the VPN container can have failed or been replaced
                # meanwhile. A refusal here still leaves nothing. The last look is right before the start.
                vpn_id = self._ready_vpn_container().id
                self._promote_staging(staging_dir, instance_dir)
            except BaseException:
                # Only ever this attempt's own staging dir — the target, whether
                # it pre-existed or appeared mid-flight, is never touched.
                self._remove_staging_dir(staging_dir)
                raise

        response = self._run_instance_container(
            config, bots_path, instance_name, instance_dir, gateway_certs_host_dir, vpn_id,
            # There is a source only after a resume, also after one that a controller asked for with its own flag.
            resumed_from=(resume_manifest or {}).get("resumed_from_script_config"),
        )

        # Surface the resume hook's structured warnings (CONTRACT C1's opt-out skip
        # is the first of them; CLA-M01's sizing-critical drift rides here too) on
        # the deploy response. A skipped controller means a bot came up without its
        # ledger, and sizing drift means it came up trading a different amount of
        # money than the bot it replaced; the operator who asked for that is
        # entitled to see it in the reply rather than find it in a log later.
        resume_warnings = (resume_manifest or {}).get("warnings") or []
        if resume_warnings:
            response["resume_warnings"] = resume_warnings
        # CLA-M02's unverified-coupling warning is deploy-wide, not resume-scoped:
        # it is raised for every deploy, including resume_mode="off".
        if coupling_warning:
            response["warnings"] = [coupling_warning]
        return response

    @staticmethod
    def _script_config_file(script_config: str) -> str:
        """The file name of a script configuration. A request may name it without the extension, as
        ``GET /scripts/configs/`` lists it."""
        return script_config if script_config.endswith(".yml") else f"{script_config}.yml"

    @staticmethod
    def _read_controllers_list(script_config: str) -> list:
        """The controllers that the script configuration names.

        A configuration that cannot be read refuses the deployment: nobody could tell which
        controllers the bot starts without. An empty file is one as well, a failed write leaves it.

        Raises:
            ResumeError: ``SCRIPT_CONFIG_UNREADABLE``, mapped to 409.
        """
        def refusal(reason) -> ResumeError:
            return ResumeError(
                ResumeAbortReason.SCRIPT_CONFIG_UNREADABLE,
                f"Script config '{script_config}' cannot be read: {reason}. Nothing was deployed.",
            )

        try:
            # Path relative to fs_util base_path (which is "bots")
            content = fs_util.read_yaml_file(f"conf/scripts/{script_config}")
        except Exception as e:
            raise refusal(e) from e
        if not isinstance(content, dict) or not content:
            raise refusal("it is empty or not a mapping")
        controllers_list = content.get("controllers_config")
        if controllers_list is None:  # absent or left blank: this script names no controller
            return []
        if not isinstance(controllers_list, list):
            raise refusal("its controllers_config is not a list")
        return controllers_list

    @staticmethod
    def _locate_controller_configs(
        controllers_list, source_dir: str, dest_dir: str
    ) -> List[Tuple[str, str, str]]:
        """``(name, source path, destination path)`` of every controller that the script names.

        SEC-058: the list is read back from a YAML file, so it never went through the validators of
        the request. Each entry must be one safe name, and both paths must stay in their folder.
        All entries are checked before any of the files is opened, and one bad entry refuses the
        whole deployment: a bot must not start without a controller that its script names.

        Raises:
            ResumeError: ``CONTROLLER_CONFIG_UNSAFE`` or ``CONTROLLER_CONFIG_MISSING``, mapped to 409.
        """
        located = []
        for controller_file in controllers_list:
            try:
                if not isinstance(controller_file, str):
                    raise ValueError("It is not a string.")
                validate_safe_config_name(controller_file, "controllers_config")
                source_controller_file = DockerService._ensure_contained(
                    os.path.join(source_dir, controller_file), source_dir, "controllers_config")
                destination_controller_file = DockerService._ensure_contained(
                    os.path.join(dest_dir, controller_file), dest_dir, "controllers_config")
            except ValueError as e:
                raise ResumeError(
                    ResumeAbortReason.CONTROLLER_CONFIG_UNSAFE,
                    f"The script names an unsafe controller config: {controller_file!r}. {e} Nothing was deployed.",
                ) from e
            if not os.path.isfile(source_controller_file):
                raise ResumeError(
                    ResumeAbortReason.CONTROLLER_CONFIG_MISSING,
                    f"The script names controller config '{controller_file}', which is not in "
                    f"'{source_dir}'. Nothing was deployed.",
                )
            located.append((controller_file, source_controller_file, destination_controller_file))
        return located

    @staticmethod
    def _check_controller_configs(located: List[Tuple[str, str, str]]) -> None:
        """Refuse controller files that the engine would not run all of (API-4.1). ``located`` is the answer of
        ``_locate_controller_configs``.

        The engine keeps its controllers by ``id``, so of two files with the same one only the second runs. A file
        without ``controller_type`` or ``controller_name`` it skips with a line in its log. The bot starts either way.
        A file without an ``id`` gets one of its own from the engine. An ``id`` that is there and blank is no such file.

        Raises:
            ResumeError: ``CONTROLLER_CONFIG_INVALID``, mapped to 409. Or ``RESUME_FLAG_INVALID`` as before for a file
                whose ``resume_mode`` cannot be used, also when nothing else in it can be read.
        """
        def refusal(message: str) -> ResumeError:
            return ResumeError(ResumeAbortReason.CONTROLLER_CONFIG_INVALID, f"{message} Nothing was deployed.")

        file_of_id: Dict[str, str] = {}
        for controller_file, source_controller_file, _ in located:
            try:
                with open(source_controller_file, "rb") as file:
                    source_text = file.read().decode("utf-8")
                stage_controller_config(source_text, controller_name=controller_file)  # only for its refusals
                content = yaml.safe_load(source_text)
            except (OSError, ValueError, yaml.YAMLError) as e:
                raise refusal(f"Controller config '{controller_file}' cannot be read: {e}.") from e
            if not isinstance(content, dict):
                raise refusal(f"Controller config '{controller_file}' is empty or not a mapping.")
            for field in ("controller_type", "controller_name"):
                value = content.get(field)
                if not isinstance(value, str) or not value.strip():
                    raise refusal(f"Controller config '{controller_file}' has no text in '{field}', so the bot would "
                                  f"start without this controller.")
            if "id" not in content:
                continue
            controller_id = "" if content["id"] is None else str(content["id"]).strip()
            if controller_id in file_of_id:
                raise refusal(f"Controller configs '{file_of_id[controller_id]}' and '{controller_file}' have the same "
                              f"id '{controller_id}', so the bot would not run both.")
            file_of_id[controller_id] = controller_file

    @staticmethod
    def _stage_controller_configs(
        controllers_list, source_dir: str, dest_dir: str
    ) -> Dict[str, str]:
        """Stage each referenced controller yml into ``dest_dir`` (CTRLRESUME P1,
        §2 "Strip at staging").

        A yml carrying a top-level ``resume_mode`` flag is copied through the
        shared ``stage_controller_config`` filter, which strips ONLY that line
        (the engine sets ``extra="forbid"`` — an unknown key fails its config
        load) and fail-closed verifies the result; an invalid or unstrippable
        flag raises ``ResumeError(RESUME_FLAG_INVALID)`` and aborts the deploy. A
        NON-flagged yml keeps today's plain ``shutil.copy2`` — byte-identical,
        metadata preserved, the filter never touching it.

        Returns ``{controller_file: resume_mode}`` for every controller staged
        (absent flag -> ``"off"``), the single collection point phase 3 feeds to
        the resume gate. An unsafe entry or a missing file raises before the first
        file is opened (``_locate_controller_configs``).
        """
        resume_flags: Dict[str, str] = {}
        located = DockerService._locate_controller_configs(controllers_list, source_dir, dest_dir)
        for controller_file, source_controller_file, destination_controller_file in located:
            # Read as bytes and decode utf-8 (YAML's mandated encoding) so the
            # flag can be parsed; the source file itself is never mutated.
            with open(source_controller_file, "rb") as fh:
                source_text = fh.read().decode("utf-8")
            staged_text, flag = stage_controller_config(
                source_text, controller_name=controller_file
            )

            if flag.present:
                # ``newline=""`` disables newline translation so the stripped
                # copy is byte-identical to the source outside the removed line.
                with open(destination_controller_file, "w", encoding="utf-8", newline="") as fh:
                    fh.write(staged_text)
                logger.info(
                    "Staged controller config %s (resume_mode='%s' stripped for the engine)",
                    controller_file,
                    flag.mode,
                )
            else:
                shutil.copy2(source_controller_file, destination_controller_file)
                logger.info(f"Copied controller config: {controller_file}")
            resume_flags[controller_file] = flag.mode
        return resume_flags

    async def _stage_instance(
        self,
        config: V2ControllerDeployment,
        staging_dir: str,
        instance_name: str,
        source_credentials_dir: str,
    ):
        """Build the complete instance inside ``staging_dir``: conf, client
        config, and the seeded ``data/``. Nothing here touches the target path,
        so a failure at any point leaves the bot tree exactly as it was.

        Returns:
            ``(gateway_certs_host_dir, resume_manifest)``. ``resume_manifest`` is
            ``None`` when the resume hook did not run (``resume_mode == "off"``);
            the caller reads its ``warnings`` onto the deploy response.
        """
        # ``fs_util`` paths are relative to its base ("bots"); the instance is
        # still under its staging name at this point.
        staging_fs_rel = f"instances/{os.path.basename(staging_dir)}"

        script_config_dir = os.path.join("bots", 'conf', 'scripts')
        controllers_config_dir = os.path.join("bots", 'conf', 'controllers')
        destination_scripts_config_dir = os.path.join(staging_dir, 'conf', 'scripts')
        destination_controllers_config_dir = os.path.join(staging_dir, 'conf', 'controllers')

        # Everything the script names is checked before anything is copied, the credentials included.
        controllers_list = []
        if config.script_config:
            script_config_file = self._script_config_file(config.script_config)
            controllers_list = self._read_controllers_list(script_config_file)
            self._check_controller_configs(self._locate_controller_configs(
                controllers_list, controllers_config_dir, destination_controllers_config_dir))

        # Copy credentials into the staging instance. The staging dir is fresh,
        # so conf/ cannot already exist — the old rmtree-then-recopy of an
        # existing conf/ (which destroyed a live instance's connector configs on
        # a same-name redeploy) is gone with the reuse path that needed it.
        destination_credentials_dir = os.path.join(staging_dir, 'conf')
        shutil.copytree(source_credentials_dir, destination_credentials_dir)

        # CTRLRESUME P1 — single collection point for the controller-level
        # resume_mode flags gathered while staging their ymls. Kept inert this
        # phase (built and returned to no one who acts on it yet); phase 3 reads
        # it at the resume gate below to activate a flag-driven resume.
        controller_resume_flags: Dict[str, str] = {}

        # Copy specific script config and referenced controllers if provided. Whatever fails here
        # aborts the deploy: a bot with only some of its controllers must never start.
        if config.script_config:
            os.makedirs(destination_scripts_config_dir, exist_ok=True)

            # Copy the specific script config file
            shutil.copy2(
                os.path.join(script_config_dir, script_config_file),
                os.path.join(destination_scripts_config_dir, script_config_file),
            )

            # If there are controllers referenced, copy them
            if controllers_list:
                os.makedirs(destination_controllers_config_dir, exist_ok=True)
                controller_resume_flags = self._stage_controller_configs(
                    controllers_list,
                    controllers_config_dir,
                    destination_controllers_config_dir,
                )
        # Path relative to fs_util base_path (which is "bots"). Read/written
        # under the staging name, but the instance_id written INTO it is the
        # final instance name — that is the bot's identity, not its build
        # location.
        conf_file_path = f"{staging_fs_rel}/conf/conf_client.yml"
        client_config = fs_util.read_yaml_file(conf_file_path)
        client_config['instance_id'] = instance_name

        # SEC: a broker that rejects anonymous connections (see the EMQX_AUTHENTICATION__* block in
        # docker-compose.yml) needs every instance to present the login that the API itself uses —
        # the credential templates under bots/credentials/ ship with empty mqtt_username/password.
        # Without a configured login both fields stay as the template has them.
        # mqtt_host is deliberately left untouched in either case: the bot runs in the network of the VPN
        # container (_get_bot_network_mode), which need not be the network of the
        # API. The address the API uses may not lead to the broker from there; the template's does.
        if settings.broker.login_is_configured():
            mqtt_bridge = client_config.get('mqtt_bridge') or {}
            mqtt_bridge['mqtt_username'] = settings.broker.username
            mqtt_bridge['mqtt_password'] = settings.broker.password
            client_config['mqtt_bridge'] = mqtt_bridge

        # SEC-048: point the instance at the secured (mTLS) Gateway and give it the shared
        # cert set. Cert keys are decrypted inside the container with CONFIG_PASSWORD, so this
        # is only enabled when a config password is set. Generation is idempotent: the instance
        # reuses (or seeds) the same CA the Gateway uses.
        # On the NAS no Gateway certificates are created, so there the bot keeps the Gateway section of
        # its template and gets no certificates.
        gateway_certs_host_dir = None
        if settings.security.config_password and not runs_on_the_nas(settings.security):
            # Generate/locate the shared cert set (written to the local-base dir) and resolve the
            # matching HOST path for the bind-mount source.
            ensure_gateway_certs(settings.security.config_password)
            gateway_certs_host_dir = gateway_certs_dir(host=True)
            gateway_section = client_config.get('gateway') or {}
            gateway_section['gateway_use_ssl'] = True
            client_config['gateway'] = gateway_section

        fs_util.dump_dict_to_yaml(conf_file_path, client_config)

        # Copy-forward resume hook (COPY_FORWARD_HOOK_DESIGN.md §3/§4): seed the new
        # instance's data/ from the prior run's state files — after config staging
        # (the staged controller YAMLs drive the copy set) and strictly before
        # containers.create. With resume_mode "off" the hook is not invoked and the
        # deploy path is identical to pre-hook behavior. On any ResumeError the hook
        # logs bot_resume_failed, removes the staging dir it was told this attempt
        # created, and re-raises — the container never starts on a failed or
        # partial seed, and the promote never happens.
        # CTRLRESUME P3 — activation gate (§3). The hook now runs when the request
        # resumes OR when >=1 staged controller carried resume_mode: latest. When
        # the request itself resumes, the flags are IGNORED downstream (request
        # wins outright); with the request off, the flags drive a controller-
        # identity resume. Neither -> hook not invoked, identical to today.
        flagged = any(mode == "latest" for mode in controller_resume_flags.values())
        resume_manifest = None
        if config.resume_mode != "off" or flagged:
            resume_manifest = await seed_resume_state(
                deployment=config,
                new_instance_dir=Path(staging_dir),
                bots_path=Path("bots"),
                docker_client=self.client,
                db_manager=self.db_manager,
                # Identity is the final instance name — never the staging dir's
                # name, which would strip to the wrong base and break `latest`.
                new_instance_name=instance_name,
                created_by_this_attempt=True,
                controller_resume_flags=controller_resume_flags,
            )

        return gateway_certs_host_dir, resume_manifest

    def _run_instance_container(
        self,
        config: V2ControllerDeployment,
        bots_path: str,
        instance_name: str,
        instance_dir: str,
        gateway_certs_host_dir,
        vpn_id: str,
        resumed_from: Optional[str] = None,
    ):
        """Launch the container for an instance that is fully built and promoted, in the network of the
        VPN container ``vpn_id``. ``resumed_from`` is the SCRIPT_CONFIG of the bot that it resumes.

        That container is checked once more between the creation of the new one, which can take long, and its
        start. The new container is read back after its start. One that is not known to be in that network is
        stopped and removed at once; no setting skips this. The same reading decides when the start gave an
        error: its answer can be lost while the bot runs. A bot that is seen to run in that network is kept,
        because it can have orders by then.

        Raises:
            ResumeError: ``VPN_NOT_READY`` or ``BOT_OUTSIDE_VPN``, mapped to 409.
            RuntimeError: Docker gave no answer to the start, and the bot does not run. Says what came of it.
        """
        # Set up Docker volumes
        instance_conf = os.path.abspath(os.path.join(bots_path, instance_dir, 'conf'))
        instance_connectors = os.path.abspath(os.path.join(bots_path, instance_dir, 'conf', 'connectors'))
        instance_scripts = os.path.abspath(os.path.join(bots_path, instance_dir, 'conf', 'scripts'))
        instance_controllers = os.path.abspath(os.path.join(bots_path, instance_dir, 'conf', 'controllers'))
        instance_data = os.path.abspath(os.path.join(bots_path, instance_dir, 'data'))
        instance_logs = os.path.abspath(os.path.join(bots_path, instance_dir, 'logs'))
        shared_scripts = os.path.abspath(os.path.join(bots_path, "bots", 'scripts'))
        shared_controllers = os.path.abspath(os.path.join(bots_path, "bots", 'controllers'))

        volumes = {
            instance_conf: {'bind': '/home/hummingbot/conf', 'mode': 'rw'},
            instance_connectors: {'bind': '/home/hummingbot/conf/connectors', 'mode': 'rw'},
            instance_scripts: {'bind': '/home/hummingbot/conf/scripts', 'mode': 'rw'},
            instance_controllers: {'bind': '/home/hummingbot/conf/controllers', 'mode': 'rw'},
            instance_data: {'bind': '/home/hummingbot/data', 'mode': 'rw'},
            instance_logs: {'bind': '/home/hummingbot/logs', 'mode': 'rw'},
            shared_scripts: {'bind': '/home/hummingbot/scripts', 'mode': 'rw'},
            shared_controllers: {'bind': '/home/hummingbot/controllers', 'mode': 'rw'},
        }

        # SEC-048: mount the shared mTLS certs read-only where hummingbot reads them
        # (root_path()/certs == /home/hummingbot/certs inside the instance container).
        if gateway_certs_host_dir:
            volumes[gateway_certs_host_dir] = {'bind': '/home/hummingbot/certs', 'mode': 'ro'}

        # Set up environment variables
        environment = {}
        password = settings.security.config_password
        if password:
            environment["CONFIG_PASSWORD"] = password

        if config.script_config:
            if password:
                environment['SCRIPT_CONFIG'] = self._script_config_file(config.script_config)
            else:
                return {"success": False, "message": "Password not provided. We cannot start the bot without a password."}

        if resumed_from:
            environment["RESUMED_FROM_SCRIPT_CONFIG"] = resumed_from

        if config.headless:
            environment["HEADLESS_MODE"] = "true"

        log_config = LogConfig(
            type="json-file",
            config={
                'max-size': '10m',
                'max-file': "5",
            })
        network_mode = f"container:{vpn_id}"
        labels = self._get_compose_labels(instance_name)
        logger.info(
            f"Launching bot '{instance_name}' with "
            f"network_mode={network_mode}, labels={labels}"
        )
        try:
            # Created and started in two steps: containers.run() pulls an image that is not on the machine.
            container = self.client.containers.create(
                image=config.image,
                name=instance_name,
                volumes=volumes,
                environment=environment,
                network_mode=network_mode,
                labels=labels,
                security_opt=["no-new-privileges"],
                detach=True,
                tty=True,
                stdin_open=True,
                log_config=log_config,
                stop_timeout=BOT_STOP_TIMEOUT,
            )
        except DockerException as e:
            return {"success": False, "message": str(e)}

        try:
            self._ready_vpn_container(vpn_id)
        except ResumeError as refused:
            try:
                container.remove(force=True)
                outcome = "The bot was not started, and its container was removed."
            except Exception as e:
                logger.error(f"Could not remove the container of bot '{instance_name}', which was not started: {e!r}")
                outcome = "The bot was not started, but its container could not be removed. Remove it by hand."
            raise ResumeError(refused.reason, f"{refused.message} {outcome}") from refused

        start_error = None
        try:
            container.start()
        except Exception as e:
            logger.error(f"The start of the new bot '{instance_name}' gave an error: {e!r}")
            start_error = e

        try:
            container.reload()
            actual_network_mode = container.attrs["HostConfig"]["NetworkMode"]
            runs = (container.attrs.get("State") or {}).get("Status") == "running"
        except Exception as e:
            logger.error(f"Could not read back the new bot '{instance_name}': {e}")
            actual_network_mode, runs = None, False
        if actual_network_mode == network_mode and (start_error is None or runs):
            return {"success": True, "message": f"Instance {instance_name} created successfully."}

        outcome = self._discard_container(container, instance_name)
        if actual_network_mode == network_mode:
            message = f"{start_error} {outcome}"
            if isinstance(start_error, DockerException):
                return {"success": False, "message": message}
            # No answer at all, for example a timeout. The routes answer 500, as for every other error like it.
            raise RuntimeError(message) from start_error
        raise ResumeError(
            ResumeAbortReason.BOT_OUTSIDE_VPN,
            f"Bot '{instance_name}' is not known to be in the network of the VPN container. {outcome}",
        )

    @staticmethod
    def _discard_container(container, instance_name: str) -> str:
        """Stop a new bot at once and remove it. Returns what came of it, for the answer to the caller."""
        try:
            container.stop(timeout=0)
        except Exception as e:
            logger.error(f"Could not stop the new bot '{instance_name}', removing it by force: {e}")
        try:
            container.remove(force=True)
        except NotFound:
            pass  # it is gone already
        except Exception as e:
            logger.critical(f"The new bot '{instance_name}' could NOT be removed and may still run: {e}")
            return ("Its container could NOT be removed and may still run. Stop and remove it by hand at once, then look "
                    "for its open orders on the exchange.")
        return ("Its container was stopped and removed. If the bot ran before that, orders of it can still be open on "
                "the exchange: look there.")

    def _start_cleanup_thread(self):
        """Start the background cleanup thread"""
        if self._cleanup_thread is None or not self._cleanup_thread.is_alive():
            self._cleanup_thread = threading.Thread(target=self._periodic_cleanup, daemon=True)
            self._cleanup_thread.start()
            logger.info("Started Docker pull status cleanup thread")

    def _periodic_cleanup(self):
        """Periodically clean up old pull status entries"""
        while not self._stop_cleanup.is_set():
            try:
                self._cleanup_old_pull_status()
            except Exception as e:
                logger.error(f"Error in cleanup thread: {e}")

            # Wait for the next cleanup interval
            self._stop_cleanup.wait(self.CLEANUP_INTERVAL_SECONDS)

    def _cleanup_old_pull_status(self):
        """Remove old entries to prevent memory growth"""
        current_time = time.time()
        to_remove = []

        # Find entries older than max age
        for image_name, status_info in self._pull_status.items():
            # Skip ongoing pulls
            if status_info["status"] == "pulling":
                continue

            # Check age of completed/failed operations
            end_time = status_info.get("completed_at") or status_info.get("failed_at")
            if end_time and (current_time - end_time > self.PULL_STATUS_MAX_AGE_SECONDS):
                to_remove.append(image_name)

        # Remove old entries
        for image_name in to_remove:
            del self._pull_status[image_name]
            logger.info(f"Cleaned up old pull status for {image_name}")

        # If still over limit, remove oldest completed/failed entries
        if len(self._pull_status) > self.PULL_STATUS_MAX_ENTRIES:
            completed_entries = [
                (name, info) for name, info in self._pull_status.items()
                if info["status"] in ["completed", "failed"]
            ]
            # Sort by end time (oldest first)
            completed_entries.sort(
                key=lambda x: x[1].get("completed_at") or x[1].get("failed_at") or 0
            )

            # Remove oldest entries to get under limit
            excess_count = len(self._pull_status) - self.PULL_STATUS_MAX_ENTRIES
            for i in range(min(excess_count, len(completed_entries))):
                del self._pull_status[completed_entries[i][0]]
                logger.info(f"Cleaned up excess pull status for {completed_entries[i][0]}")

    def pull_image_async(self, image_name: str):
        """Start pulling a Docker image asynchronously with status tracking. A bot's image is refused."""
        if self._is_bot_image(image_name):
            return self._failure(
                f"Image '{image_name}' is of the repository of the setting DOCKER_BOT_IMAGE. The image of a bot is never "
                f"pulled; it has to be brought to this machine by hand.", error="bot_image")

        # Check if pull is already in progress
        if image_name in self._pull_status:
            current_status = self._pull_status[image_name]
            if current_status["status"] == "pulling":
                return {
                    "message": f"Pull already in progress for {image_name}",
                    "status": "in_progress",
                    "started_at": current_status["started_at"],
                    "image_name": image_name
                }

        # Start the pull in a background thread
        threading.Thread(target=self._pull_image_with_tracking, args=(image_name,), daemon=True).start()

        return {
            "message": f"Pull started for {image_name}",
            "status": "started",
            "image_name": image_name
        }

    def _pull_image_with_tracking(self, image_name: str):
        """Background task to pull Docker image with status tracking"""
        try:
            self._pull_status[image_name] = {
                "status": "pulling",
                "started_at": time.time(),
                "progress": "Starting pull..."
            }

            # Use the synchronous pull method
            result = self.pull_image_sync(image_name)

            if result.get("success"):
                self._pull_status[image_name] = {
                    "status": "completed",
                    "started_at": self._pull_status[image_name]["started_at"],
                    "completed_at": time.time(),
                    "result": result
                }
            else:
                self._pull_status[image_name] = {
                    "status": "failed",
                    "started_at": self._pull_status[image_name]["started_at"],
                    "failed_at": time.time(),
                    "error": result.get("error", "Unknown error")
                }
        except Exception as e:
            self._pull_status[image_name] = {
                "status": "failed",
                "started_at": self._pull_status[image_name].get("started_at", time.time()),
                "failed_at": time.time(),
                "error": str(e)
            }

    def get_all_pull_status(self):
        """Get status of all pull operations"""
        operations = {}
        for image_name, status_info in self._pull_status.items():
            status_copy = status_info.copy()

            # Add duration for each operation
            start_time = status_copy.get("started_at")
            if start_time:
                if status_copy["status"] == "pulling":
                    status_copy["duration_seconds"] = round(time.time() - start_time, 2)
                elif "completed_at" in status_copy:
                    status_copy["duration_seconds"] = round(status_copy["completed_at"] - start_time, 2)
                elif "failed_at" in status_copy:
                    status_copy["duration_seconds"] = round(status_copy["failed_at"] - start_time, 2)

            operations[image_name] = status_copy

        return {
            "pull_operations": operations,
            "total_operations": len(operations)
        }

    def cleanup(self):
        """Clean up resources when shutting down"""
        self._stop_cleanup.set()
        if self._cleanup_thread:
            self._cleanup_thread.join(timeout=1)
