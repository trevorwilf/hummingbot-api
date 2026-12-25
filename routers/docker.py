import asyncio
import os

from fastapi import APIRouter, Depends, HTTPException, Request

from deps import get_bot_archiver, get_bots_orchestrator, get_docker_service, refuse_on_the_nas
from models import DockerImage
from services.bots_orchestrator import BotsOrchestrator
from services.docker_service import DockerService
from services.gateway_service import GatewayService
from utils.bot_archiver import ArchiveError, BotArchiver

router = APIRouter(tags=["Docker"], prefix="/docker")

# What a DockerService failure means over HTTP. The service reports the kind of failure
# rather than raising, because its internal callers (stop-and-archive's retry loop) are
# built to carry on past one; translating it is the HTTP layer's job.
_STATUS_BY_ERROR = {
    "not_found": 404,
    "outside_vpn": 409,
    "bot_image": 409,
    "docker_error": 502,
    "archive_failed": 500,
}


def _require_api_managed_container(container_name: str) -> str:
    """Refuse a container this API did not create, by the only marker that actually
    exists: its instance directory. Container names carry no prefix, so this is the
    one check shared by remove/stop/start -- a traversing name is refused here too,
    before any of them reach the daemon.
    """
    try:
        instance_dir = DockerService.resolve_instance_dir(container_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    if not os.path.isdir(instance_dir):
        raise HTTPException(
            status_code=400,
            detail=f"This endpoint only removes bot containers managed by this API. Container "
                   f"'{container_name}' has no instance directory at '{instance_dir}'."
        )
    return instance_dir


async def refuse_during_retirement(
    request: Request, bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
) -> None:
    """Pre-flight guard for routes that would undo a stop-and-archive that is still running.

    A start brings the bot back after the retirement saw it exit, and the retirement would then
    archive the folder of a bot that trades. A removal takes the container and its own log away
    before the archive has succeeded. The cleanup names no container but removes every exited
    one, so it is refused while any bot is being retired.

    The stop route stays open: it is the owner's way to end a bot at once.
    """
    container_name = request.path_params.get("container_name")
    if container_name is None:
        retiring = sorted(bots_manager.stopping_bots)
    else:
        retiring = [container_name] if bots_manager.is_bot_stopping(container_name) else []
    if retiring:
        raise HTTPException(
            status_code=409,
            detail=f"Being stopped and archived: {', '.join(retiring)}. Try again when that has ended.",
        )


async def refuse_gateway_on_the_nas(container_name: str) -> None:
    """The guard of the Gateway routes, for the routes here that start or remove a container by its name.

    They take a container for a bot when a folder has its name, and an old folder can have Gateway's.
    """
    if container_name == GatewayService.GATEWAY_CONTAINER_NAME:
        await refuse_on_the_nas()


def _or_http_error(result):
    """Turn a DockerService failure into a status code instead of a 200 with an error body.

    These routes used to return the service's error verbatim, so a container that does
    not exist answered 200 with a raw docker-py string -- a caller checking the status
    code, which is how a caller checks, read it as a container that had been stopped.

    Only a dict carrying `success: False` is a failure; a listing route's list and a
    payload like {"images": [...]} pass through untouched.
    """
    if isinstance(result, dict) and result.get("success") is False:
        raise HTTPException(
            status_code=_STATUS_BY_ERROR.get(result.get("error"), 502),
            detail=result.get("message", "Docker operation failed"),
        )
    return result


@router.get("/running")
async def is_docker_running(docker_service: DockerService = Depends(get_docker_service)):
    """
    Check if Docker daemon is running.

    Args:
        docker_service: Docker service dependency

    Returns:
        Dictionary indicating if Docker is running
    """
    return docker_service.is_docker_running()


@router.get("/available-images/")
async def available_images(image_name: str = None, docker_service: DockerService = Depends(get_docker_service)):
    """
    Get available Docker images matching the specified name.

    Args:
        image_name: Name pattern to search for in image tags
        docker_service: Docker service dependency

    Returns:
        Dictionary with list of available image tags

    Raises:
        HTTPException: 502 if the Docker daemon refused or could not be reached
    """
    available_images = _or_http_error(docker_service.get_available_images())
    if image_name:
        return [tag for image in available_images["images"] for tag in image.tags if image_name in tag]
    return [tag for tag in available_images["images"]]


@router.get("/active-containers")
async def active_containers(name_filter: str = None, docker_service: DockerService = Depends(get_docker_service)):
    """
    Get all currently active (running) Docker containers.

    Args:
        name_filter: Optional filter to match container names (case-insensitive)
        docker_service: Docker service dependency

    Returns:
        List of active container information

    Raises:
        HTTPException: 502 if the Docker daemon refused or could not be reached
    """
    return _or_http_error(docker_service.get_active_containers(name_filter))


@router.get("/exited-containers")
async def exited_containers(name_filter: str = None, docker_service: DockerService = Depends(get_docker_service)):
    """
    Get all exited (stopped) Docker containers.

    Args:
        name_filter: Optional filter to match container names (case-insensitive)
        docker_service: Docker service dependency

    Returns:
        List of exited container information

    Raises:
        HTTPException: 502 if the Docker daemon refused or could not be reached
    """
    return _or_http_error(docker_service.get_exited_containers(name_filter))


@router.post("/clean-exited-containers", dependencies=[Depends(refuse_during_retirement)])
async def clean_exited_containers(docker_service: DockerService = Depends(get_docker_service)):
    """
    Archive this API's own exited bots locally and remove their containers.

    NOTE: Only removes containers that own a bots/instances/<name> directory. An
    unrelated exited container on the shared Docker daemon is left in place. The
    directory moves to bots/archived, and only an archive that was read back lets
    its container go.

    Args:
        docker_service: Docker service dependency

    Returns:
        {"success": true, "message": ...} once this API's exited bot containers are removed

    Raises:
        HTTPException: 409 while a bot is being stopped and archived
        HTTPException: 500 if an archive failed; that container and its directory stay, the others are removed
        HTTPException: 502 if the Docker daemon refused or could not be reached; a container that it did not
            remove keeps its directory
    """
    # An archive reads every file several times, so it does not run in the event loop.
    return _or_http_error(await asyncio.to_thread(docker_service.clean_exited_containers))


@router.post("/remove-container/{container_name}",
             dependencies=[Depends(refuse_gateway_on_the_nas), Depends(refuse_during_retirement)])
async def remove_container(
    container_name: str,
    archive_locally: bool = True,
    s3_bucket: str = None,
    docker_service: DockerService = Depends(get_docker_service),
    bot_archiver: BotArchiver = Depends(get_bot_archiver),
):
    """
    Remove a bot container created by this API and archive its bot data.

    NOTE: This endpoint only works with containers this API manages. A bot container is named
    after its instance verbatim, and owns the bots/instances/<container_name> directory that this
    endpoint archives; an unrelated container on the host has no such directory and is refused.

    A container that still runs is stopped first. This is no retirement: nobody waits for the bot to
    cancel its orders, and nothing is verified. Use /bot-orchestration/stop-and-archive-bot for a bot that trades.

    Args:
        container_name: Name of the bot container to remove
        archive_locally: Whether to archive data locally (default: True)
        s3_bucket: S3 bucket name for cloud archiving (optional)
        docker_service: Docker service dependency
        bot_archiver: Bot archiver service dependency

    Returns:
        Response from container removal operation

    Raises:
        HTTPException: 400 if the container is not a bot managed by this API
        HTTPException: 403 for Gateway on the NAS
        HTTPException: 409 while its bot is being stopped and archived
        HTTPException: 500 if archiving fails, also because the container was started again meanwhile
        HTTPException: 502 if the container is not known to have stopped, or Docker did not remove it. It keeps
            its directory then, and the same request can be made again
    """
    instance_dir = _require_api_managed_container(container_name)

    # The archive takes the folder away, so no bot may run on it any more. A container that is
    # already gone is fine, see below.
    stopped = await asyncio.to_thread(docker_service.stop_for_removal, container_name)
    if stopped.get("error") != "not_found":
        _or_http_error(stopped)

    removal = {}

    def remove():
        """The archiver calls this when the archive is complete, right before the folder goes. A
        container that stays keeps its folder: without it no route would find the container again.

        A container that is already gone is a bot whose data still needs archiving -- a removal
        that finds nothing to remove has reached the end state the caller asked for. The response
        carries `success` for a caller that wants to know which of the two happened."""
        removal.update(docker_service.remove_container(
            container_name, force=False, started_at=stopped.get("started_at")))
        if removal.get("success") is False and removal.get("error") != "not_found":
            raise ArchiveError(removal.get("message", "The container could not be removed"))

    try:
        # Archive the data. The archiver reads the archive back; without a complete one the
        # container and the folder stay.
        if archive_locally:
            await asyncio.to_thread(
                bot_archiver.archive_locally, container_name, instance_dir, before_delete=remove)
        else:
            await asyncio.to_thread(
                bot_archiver.archive_and_upload, container_name, instance_dir, bucket_name=s3_bucket,
                before_delete=remove)
    except Exception as e:
        if removal.get("error") != "not_found":
            _or_http_error(removal)
        raise HTTPException(status_code=500, detail=str(e))
    return removal


@router.post("/stop-container/{container_name}")
async def stop_container(container_name: str, docker_service: DockerService = Depends(get_docker_service)):
    """
    Stop a running Docker container created by this API.

    NOTE: This endpoint only works with containers this API manages -- see
    remove_container's note on how ownership is determined.

    Args:
        container_name: Name of the container to stop
        docker_service: Docker service dependency

    Returns:
        {"success": true, "message": ...} once the container is stopped

    Raises:
        HTTPException: 400 if the container is not a bot managed by this API
        HTTPException: 404 if no container by that name exists
        HTTPException: 502 if the Docker daemon refused or could not be reached
    """
    _require_api_managed_container(container_name)
    # In a thread: the bot has a minute to end, and the API must not stand still that long.
    return _or_http_error(await asyncio.to_thread(docker_service.stop_container, container_name))


@router.post("/start-container/{container_name}",
             dependencies=[Depends(refuse_gateway_on_the_nas), Depends(refuse_during_retirement)])
async def start_container(container_name: str, docker_service: DockerService = Depends(get_docker_service)):
    """
    Start a stopped Docker container created by this API.

    NOTE: This endpoint only works with containers this API manages -- see
    remove_container's note on how ownership is determined.

    Args:
        container_name: Name of the container to start
        docker_service: Docker service dependency

    Returns:
        {"success": true, "message": ...} once the container is started

    Raises:
        HTTPException: 400 if the container is not a bot managed by this API
        HTTPException: 403 for Gateway on the NAS
        HTTPException: 404 if no container by that name exists
        HTTPException: 409 while its bot is being stopped and archived
        HTTPException: 409 if the VPN container is not ready, or the bot was not created with its id as the network
        HTTPException: 502 if the Docker daemon refused or could not be reached
    """
    _require_api_managed_container(container_name)
    return _or_http_error(docker_service.start_container(container_name))


@router.post("/pull-image/")
async def pull_image(image: DockerImage, docker_service: DockerService = Depends(get_docker_service)):
    """
    Initiate Docker image pull as background task.
    Returns immediately with task status for monitoring.

    Args:
        image: DockerImage object containing the image name to pull
        docker_service: Docker service dependency

    Returns:
        Status of the pull operation initiation

    Raises:
        HTTPException: 409 for an image of the repository of DOCKER_BOT_IMAGE: a bot's image is never pulled
    """
    return _or_http_error(docker_service.pull_image_async(image.image_name))


@router.get("/pull-status/")
async def get_pull_status(docker_service: DockerService = Depends(get_docker_service)):
    """
    Get status of all pull operations.

    Args:
        docker_service: Docker service dependency

    Returns:
        Dictionary with all pull operations and their statuses
    """
    return docker_service.get_all_pull_status()
