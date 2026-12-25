import logging
import os
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query

from deps import get_bot_archiver, get_bots_orchestrator, get_docker_service
from models import StartBotAction, StopBotAction, V2ControllerDeployment, V2ScriptDeployment
from services.bots_orchestrator import BotNameError, BotsOrchestrator
from services.docker_service import DockerService
from services.resume_service import ResumeError, generate_instance_name, preview_resume
from utils.bot_archiver import BotArchiver
from utils.file_system import fs_util

# Create module-specific logger
logger = logging.getLogger(__name__)

router = APIRouter(tags=["Bot Orchestration"], prefix="/bot-orchestration")


@router.get("/status")
def get_active_bots_status(bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)):
    """
    Get the status of all active bots.

    Args:
        bots_manager: Bot orchestrator service dependency

    Returns:
        Dictionary with status and data containing all active bot statuses
    """
    return {"status": "success", "data": bots_manager.get_all_bots_status()}


@router.get("/mqtt")
def get_mqtt_status(bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)):
    """
    Get MQTT connection status and discovered bots.

    Args:
        bots_manager: Bot orchestrator service dependency

    Returns:
        Dictionary with MQTT connection status, discovered bots, and broker information
    """
    mqtt_connected = bots_manager.mqtt_manager.is_connected
    discovered_bots = bots_manager.mqtt_manager.get_discovered_bots()
    active_bots = list(bots_manager.active_bots.keys())

    # Check client state
    client_state = "connected" if bots_manager.mqtt_manager.is_connected else "disconnected"

    return {
        "status": "success",
        "data": {
            "mqtt_connected": mqtt_connected,
            "discovered_bots": discovered_bots,
            "active_bots": active_bots,
            "broker_host": bots_manager.broker_host,
            "broker_port": bots_manager.broker_port,
            "broker_username": bots_manager.broker_username,
            "client_state": client_state
        }
    }


@router.get("/controller-performance-latest")
async def get_latest_controller_performance(
    bot_name: str = None,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get the most recent performance snapshot for each bot/controller.
    Optionally filter by bot_name.

    CDX-009: on a snapshot-store read FAILURE this returns the normal success envelope
    with an ADDITIVE ``degraded: true`` marker rather than an empty success a panel cannot
    tell apart from 'no data' — and never a breaking 5xx. When there IS data (or the store
    is healthy-but-empty) the response is byte-identical to before:
    ``{"status": "success", "data": [...]}`` with NO ``degraded`` key.
    """
    try:
        snapshots, degraded = await bots_manager.get_latest_controller_performance_result(
            bot_name=bot_name
        )
        response = {"status": "success", "data": snapshots}
        if degraded:
            # Additive, failure-path-only: distinguishes an unavailable store from empty.
            response["degraded"] = True
        return response
    except Exception as e:
        logger.error(f"Failed to get latest controller performance: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/controller-performance-history")
async def get_controller_performance_history(
    bot_name: str = None,
    controller_id: str = None,
    limit: int = Query(default=100, le=1000),
    cursor: str = None,
    start_time: str = None,
    end_time: str = None,
    interval: str = Query(default="5m", pattern="^(5m|15m|30m|1h|4h|12h|1d)$"),
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get historical controller performance snapshots with pagination and interval sampling.
    """
    try:
        parsed_start = datetime.fromisoformat(start_time) if start_time else None
        parsed_end = datetime.fromisoformat(end_time) if end_time else None
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid datetime format: {e}")

    try:
        history, next_cursor, has_more = await bots_manager.get_controller_performance_history(
            bot_name=bot_name,
            controller_id=controller_id,
            limit=limit,
            cursor=cursor,
            start_time=parsed_start,
            end_time=parsed_end,
            interval=interval
        )
        return {
            "status": "success",
            "data": history,
            "pagination": {
                "next_cursor": next_cursor,
                "has_more": has_more,
                "limit": limit,
                "interval": interval,
            }
        }
    except Exception as e:
        logger.error(f"Failed to get controller performance history: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/{bot_name}/status")
def get_bot_status(bot_name: str, bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)):
    """
    Get the status of a specific bot.

    Args:
        bot_name: Name of the bot to get status for
        bots_manager: Bot orchestrator service dependency

    Returns:
        Dictionary with bot status information

    Raises:
        HTTPException: 404 if bot not found
    """
    response = bots_manager.get_bot_status(bot_name)
    if not response:
        raise HTTPException(status_code=404, detail="Bot not found")
    return {
        "status": "success",
        "data": response
    }


@router.get("/{bot_name}/history")
async def get_bot_history(
    bot_name: str,
    days: int = 0,
    verbose: bool = False,
    precision: int = None,
    timeout: float = 30.0,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get trading history for a bot with optional parameters.

    Args:
        bot_name: Name of the bot to get history for
        days: Number of days of history to retrieve (0 for all)
        verbose: Whether to include verbose output
        precision: Decimal precision for numerical values
        timeout: Timeout in seconds for the operation
        bots_manager: Bot orchestrator service dependency

    Returns:
        Dictionary with bot trading history
    """
    response = await bots_manager.get_bot_history(
        bot_name,
        days=days,
        verbose=verbose,
        precision=precision,
        timeout=timeout
    )
    return {"status": "success", "response": response}


@router.post("/start-bot")
async def start_bot(
    action: StartBotAction,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator),
    docker_manager: DockerService = Depends(get_docker_service)
):
    """
    Start the strategy of a running bot container again, with the configuration ``conf`` or else the one that
    the bot was deployed with. This waits for the answer of the bot. Nothing is sent to a bot whose container is
    not known to be in the network of the VPN container.

    Args:
        action: StartBotAction containing bot configuration parameters
        bots_manager: Bot orchestrator service dependency
        docker_manager: Docker service dependency

    Returns:
        Dictionary with status and response from bot start operation. The status is "success" only when the
        bot itself said so. Otherwise it is "error", and the message in the response is the bot's refusal or says
        that the bot gave no answer, or why nothing was sent. When the bot answered, the response also has its
        own status (200 or 400) and msg.
    """
    response = await bots_manager.start_bot(
        action.bot_name, docker_manager, log_level=action.log_level, script=action.script,
        conf=action.conf, async_backend=action.async_backend
    )

    # Bot run tracking simplified - only track deployment and stop times

    return {"status": "success" if response.get("success") else "error", "response": response}


@router.post("/stop-bot")
async def stop_bot(
    action: StopBotAction,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Stop a bot with the specified configuration.

    With skip_order_cancellation the bot leaves its orders on the exchange. The run remembers that, and a
    stop-and-archive that follows cannot verify it.

    Args:
        action: StopBotAction containing bot stop parameters
        bots_manager: Bot orchestrator service dependency

    Returns:
        Dictionary with status and response from bot stop operation
    """
    # Capture final status BEFORE stopping (performance data is cleared on stop)
    final_status = None
    try:
        final_status = bots_manager.get_bot_status(action.bot_name)
        logger.info(f"Captured final status for {action.bot_name} before stopping")
    except Exception as e:
        logger.warning(f"Failed to capture final status for {action.bot_name}: {e}")

    response = await bots_manager.stop_bot(
        action.bot_name, skip_order_cancellation=action.skip_order_cancellation,
        async_backend=action.async_backend
    )

    # Update bot run status to STOPPED if stop was successful
    if response.get("success"):
        try:
            await bots_manager.mark_bot_run_stopped(action.bot_name, final_status=final_status)
        except Exception as e:
            logger.error(f"Failed to update bot run status: {e}")
            # Don't fail the stop operation if bot run update fails

    return {"status": "success", "response": response}


@router.get("/bot-runs")
async def get_bot_runs(
    bot_name: str = None,
    account_name: str = None,
    strategy_type: str = None,
    strategy_name: str = None,
    run_status: str = None,
    deployment_status: str = None,
    limit: int = 100,
    offset: int = 0,
    include_final_status: bool = False,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get bot runs with optional filtering.

    Args:
        bot_name: Filter by bot name
        account_name: Filter by account name
        strategy_type: Filter by strategy type (script or controller)
        strategy_name: Filter by strategy name
        run_status: Filter by run status (CREATED, RUNNING, STOPPED, ERROR)
        deployment_status: Filter by deployment status (DEPLOYED, FAILED, ARCHIVED)
        limit: Maximum number of results to return
        offset: Number of results to skip
        include_final_status: Include the final status snapshot for each run. Off by
            default because the blob can be ~89 KB per record (~99% of the payload);
            use GET /bot-runs/{bot_run_id} to fetch it for a single run.
        bots_manager: Bot orchestrator service dependency

    Returns:
        List of bot runs with their details
    """
    try:
        runs_data = await bots_manager.get_bot_runs(
            bot_name=bot_name,
            account_name=account_name,
            strategy_type=strategy_type,
            strategy_name=strategy_name,
            run_status=run_status,
            deployment_status=deployment_status,
            limit=limit,
            offset=offset,
            include_final_status=include_final_status
        )

        return {
            "status": "success",
            "data": runs_data,
            "total": len(runs_data),
            "limit": limit,
            "offset": offset
        }
    except Exception as e:
        logger.error(f"Failed to get bot runs: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/bot-runs/stats")
async def get_bot_run_stats(
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get statistics about bot runs.

    Args:
        bots_manager: Bot orchestrator service dependency

    Returns:
        Bot run statistics
    """
    try:
        stats = await bots_manager.get_bot_run_stats()
        return {"status": "success", "data": stats}
    except Exception as e:
        logger.error(f"Failed to get bot run stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/bot-runs/{bot_run_id}")
async def get_bot_run_by_id(
    bot_run_id: int,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Get a specific bot run by ID.

    Args:
        bot_run_id: ID of the bot run
        bots_manager: Bot orchestrator service dependency

    Returns:
        Bot run details

    Raises:
        HTTPException: 404 if bot run not found
    """
    try:
        run_dict = await bots_manager.get_bot_run_by_id(bot_run_id)

        if not run_dict:
            raise HTTPException(status_code=404, detail=f"Bot run {bot_run_id} not found")

        return {"status": "success", "data": run_dict}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get bot run {bot_run_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.delete("/bot-runs/{bot_run_id}")
async def delete_bot_run(
    bot_run_id: int,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Delete a bot run record by ID.

    Args:
        bot_run_id: ID of the bot run to delete
        bots_manager: Bot orchestrator service dependency

    Returns:
        Confirmation of deletion

    Raises:
        HTTPException: 404 if bot run not found
    """
    try:
        result = await bots_manager.delete_bot_run(bot_run_id)

        if not result:
            raise HTTPException(status_code=404, detail=f"Bot run {bot_run_id} not found")

        return {
            "status": "success",
            "message": f"Bot run {bot_run_id} deleted successfully",
            "bot_name": result["bot_name"],
            "archived_folder_deleted": result["archived_folder_deleted"]
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to delete bot run {bot_run_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/stop-and-archive-bot/{bot_name}")
async def stop_and_archive_bot(
    bot_name: str,
    background_tasks: BackgroundTasks,
    skip_order_cancellation: bool = False,
    archive_locally: bool = True,
    s3_bucket: str = None,
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator),
    docker_manager: DockerService = Depends(get_docker_service),
    bot_archiver: BotArchiver = Depends(get_bot_archiver)
):
    """
    Gracefully stop a bot and archive its data in the background.
    This initiates a background task that will:
    1. Stop the bot trading process via MQTT; the bot cancels its open orders
    2. Wait for the bot's own record that the stop is complete, for an exchange that shows no open
       order of the bot, and for late fills
    3. Monitor and stop the Docker container
    4. Archive the bot data (locally or to S3) and read the archive back
    5. Remove the container, unless the archive failed or is not complete

    The run is VERIFIED only when all of this is confirmed. A bot of an older build sends no record of a
    complete stop, so its run is archived but not verified. With skip_order_cancellation the bot leaves
    its orders on the exchange, and the run cannot be verified.

    The bot name is the name of its container. If this API manages no container of that name, the
    only one that matches with the older "hummingbot-" prefix added or removed is used. If none or
    several match, an error with the reason is returned and nothing is touched.

    Returns immediately with a success message while the process continues in the background.
    """
    try:
        active_bots = list(bots_manager.active_bots.keys())

        def refused(message: str, reason: str):
            return {
                "status": "error",
                "message": message,
                "details": {
                    "bot_name": bot_name,
                    "active_bots": active_bots,
                    "reason": reason
                }
            }

        # The one resolution of the name: the bot of this answer is the bot that the task retires.
        try:
            container_name = await bots_manager.resolve_bot_name(bot_name)
        except BotNameError as e:
            return refused(f"Bot '{bot_name}' cannot be stopped and archived: {e}. Nothing was touched.", str(e))

        if container_name not in active_bots:
            return refused(
                f"Bot '{container_name}' not found in active bots. "
                f"Active bots: {active_bots}. Cannot perform graceful shutdown.",
                "Bot must be actively managed via MQTT for graceful shutdown"
            )

        if bots_manager.is_bot_stopping(container_name):
            return refused(
                f"Bot '{container_name}' is already being stopped and archived.",
                "A stop and archive process is already running for this bot"
            )

        # Add the background task
        background_tasks.add_task(
            bots_manager.stop_and_archive_bot,
            bot_name=container_name,
            requested_as=bot_name,
            skip_order_cancellation=skip_order_cancellation,
            archive_locally=archive_locally,
            s3_bucket=s3_bucket,
            docker_manager=docker_manager,
            bot_archiver=bot_archiver
        )

        return {
            "status": "success",
            "message": f"Stop and archive process started for bot {container_name}",
            "details": {
                "bot_name": bot_name,
                "container_name": container_name,
                "process": (
                    "The bot will be gracefully stopped, archived, and removed in the background. "
                    "This process typically takes 20-30 seconds."
                )
            }
        }

    except Exception as e:
        logging.error(f"Error initiating stop_and_archive_bot for {bot_name}: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/deploy-v2-controllers")
async def deploy_v2_controllers(
    deployment: V2ControllerDeployment,
    docker_manager: DockerService = Depends(get_docker_service),
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Deploy a V2 strategy with controllers by generating the script config and creating the instance.
    This endpoint simplifies the deployment process for V2 controller strategies.

    Args:
        deployment: V2ControllerDeployment configuration
        docker_manager: Docker service dependency

    Returns:
        Dictionary with deployment response and generated configuration details

    Raises:
        HTTPException: 409 if the deployment is refused, e.g. without the VPN container or the bot's image
        HTTPException: 500 if deployment fails
    """
    try:
        # Asked here as well, before the script config below is written: a refusal leaves no file at all.
        docker_manager.check_bot_start(deployment.image)

        # Unique instance name: timestamp + sub-second + entropy (CDX-001 — a
        # second-granular stamp alone let two deploys of one base name in the
        # same second generate the same name and collide on the directory).
        unique_instance_name = generate_instance_name(deployment.instance_name)
        # The script config keeps its 1:1 naming with the instance it configures.
        script_config_filename = f"{unique_instance_name}.yml"

        # Ensure controller config names have .yml extension
        controllers_with_extension = []
        for controller in deployment.controllers_config:
            if not controller.endswith('.yml'):
                controllers_with_extension.append(f"{controller}.yml")
            else:
                controllers_with_extension.append(controller)

        # Create the script config content
        # Note: candles_config and markets removed - they're optional and empty,
        # and older hummingbot versions don't expect them in the config
        script_config_content = {
            "script_file_name": "v2_with_controllers.py",
            "controllers_config": controllers_with_extension,
        }

        # Add optional drawdown parameters if provided
        if deployment.max_global_drawdown_quote is not None:
            script_config_content["max_global_drawdown_quote"] = deployment.max_global_drawdown_quote
        if deployment.max_controller_drawdown_quote is not None:
            script_config_content["max_controller_drawdown_quote"] = deployment.max_controller_drawdown_quote

        # Save the script config to the scripts directory
        scripts_dir = os.path.join("conf", "scripts")

        script_config_path = os.path.join(scripts_dir, script_config_filename)
        try:
            fs_util.dump_dict_to_yaml(script_config_path, script_config_content)

            logging.info(f"Generated script config: {script_config_filename} with content: {script_config_content}")

            # Set generated config on the deployment and deploy
            deployment.instance_name = unique_instance_name
            deployment.script_config = script_config_filename
            response = await docker_manager.create_hummingbot_instance(deployment)
        except BaseException:
            # The script config was written for this instance alone, so it goes when the deploy fails before
            # the instance has its name. Once the instance is there, both stay.
            if not fs_util.path_exists(os.path.join("instances", unique_instance_name)):
                try:
                    fs_util.delete_file(scripts_dir, script_config_filename)
                except FileNotFoundError:
                    pass  # it was never written
                except OSError as e:
                    logger.warning(f"Could not remove script config {script_config_filename} of a failed deploy: {e}")
            raise

        if response.get("success"):
            response["script_config_generated"] = script_config_filename
            response["controllers_deployed"] = deployment.controllers_config
            response["unique_instance_name"] = unique_instance_name

            # Track bot run if deployment was successful
            await bots_manager.create_bot_run(
                bot_name=unique_instance_name,
                instance_name=unique_instance_name,
                strategy_type="controller",
                strategy_name="v2_with_controllers",
                account_name=deployment.credentials_profile,
                config_name=script_config_filename,
                image_version=deployment.image,
                deployment_config=deployment.dict()
            )

        return response

    except ResumeError as e:
        logging.error(f"Resume aborted for V2 controllers deploy: {e.reason.value} — {e.message}")
        raise HTTPException(
            status_code=409,
            detail={"reason": e.reason.value, "detail": e.message},
        )
    except Exception as e:
        logging.error(f"Error deploying V2 controllers: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/deploy-v2-script")
async def deploy_v2_script(
    deployment: V2ScriptDeployment,
    docker_manager: DockerService = Depends(get_docker_service),
    bots_manager: BotsOrchestrator = Depends(get_bots_orchestrator)
):
    """
    Deploy a V2 script bot with optional script configuration.
    This endpoint creates and starts a Hummingbot instance running the specified script.

    Args:
        deployment: V2ScriptDeployment configuration containing instance name, credentials,
                   optional script name and configuration
        docker_manager: Docker service dependency
        db_manager: Database manager dependency

    Returns:
        Dictionary with deployment response including instance details

    Raises:
        HTTPException: 409 if the deployment is refused, e.g. without the VPN container or the bot's image
        HTTPException: 500 if deployment fails
    """
    try:
        # Unique instance name: timestamp + sub-second + entropy (CDX-001).
        unique_instance_name = generate_instance_name(deployment.instance_name)

        # Update deployment with unique name
        deployment.instance_name = unique_instance_name

        # Create the hummingbot instance
        response = await docker_manager.create_hummingbot_instance(deployment)

        if response.get("success"):
            response["unique_instance_name"] = unique_instance_name

            # Track bot run if deployment was successful
            await bots_manager.create_bot_run(
                bot_name=unique_instance_name,
                instance_name=unique_instance_name,
                strategy_type="script",
                strategy_name=deployment.script or "default",
                account_name=deployment.credentials_profile,
                config_name=deployment.script_config,
                image_version=deployment.image,
                deployment_config=deployment.dict()
            )

        return response

    except ResumeError as e:
        logging.error(f"Resume aborted for V2 script deploy: {e.reason.value} — {e.message}")
        raise HTTPException(
            status_code=409,
            detail={"reason": e.reason.value, "detail": e.message},
        )
    except Exception as e:
        logging.error(f"Error deploying V2 script: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/deploy-v2-controllers/resume-preview")
async def preview_v2_controllers_resume(
    deployment: V2ControllerDeployment,
    docker_manager: DockerService = Depends(get_docker_service),
):
    """
    Dry-run preview: resolve the resume source, run all guards, and compute the
    copy plan — without creating directories, copying files, or starting any
    container. Docker is contacted only for the container-state guard (one
    read-only API call).

    The guards run against the REAL bots/instances/ target path the deploy would
    build (CLA-008 P1), using the deploy's own name generation and guard code,
    so a collision or a dirty destination surfaces here instead of at deploy
    time. The deploy still mints a fresh unique name when it runs, so the
    reported target.instance_name is representative, not reserved — see
    target.name_is_representative.

    Args:
        deployment: V2ControllerDeployment with resume_mode set (explicit or latest).

    Returns:
        Dict with resolved_source, resumed_from_script_config (the script configuration of
        that source, which the new bot is told), target (resolved path + representative name),
        files (planned, not yet copied — dst at real target paths), decisions,
        guard_report, and would_succeed.

    Raises:
        HTTP 409 if any guard would abort the deploy (reason + detail returned). When the source did not
        stop cleanly, ``warnings`` names the orders that the old bot left open: whoever decides about
        resume_accept_ungraceful has to know them.
        HTTP 422 on model validation errors (Pydantic, standard FastAPI).
    """
    try:
        result = await preview_resume(
            deployment=deployment,
            bots_path=Path("bots"),
            docker_client=docker_manager.client,
            db_manager=docker_manager.db_manager,
        )
        return result
    except ResumeError as e:
        raise HTTPException(
            status_code=409,
            detail={"reason": e.reason.value, "detail": e.message, "warnings": e.warnings},
        )
    except Exception as e:
        logging.error(f"Error in resume preview: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
