import logging
import secrets
from contextlib import asynccontextmanager
from typing import Annotated
from urllib.parse import urlparse

import logfire
from dotenv import load_dotenv

# Apply the patch before importing hummingbot components
from hummingbot.client.config import config_helpers

# Load environment variables early
load_dotenv()

from version import VERSION  # noqa: E402  (kept in its own module so routers can read it)

# Monkey patch save_to_yml to prevent writes to library directory


def patched_save_to_yml(yml_path, cm):
    """Patched version of save_to_yml that prevents writes to library directory"""
    import logging
    logger = logging.getLogger(__name__)
    logger.debug(f"Skipping config write to {yml_path} (patched for API mode)")
    # Do nothing - this prevents the original function from trying to write to the library directory


config_helpers.save_to_yml = patched_save_to_yml

from fastapi import Depends, FastAPI, HTTPException, Request, status  # noqa: E402
from fastapi.exceptions import RequestValidationError  # noqa: E402
from fastapi.middleware.cors import CORSMiddleware  # noqa: E402
from fastapi.middleware.gzip import GZipMiddleware  # noqa: E402
from fastapi.responses import JSONResponse  # noqa: E402
from fastapi.security import HTTPBasic, HTTPBasicCredentials  # noqa: E402
from hummingbot.client.config.client_config_map import GatewayConfigMap  # noqa: E402
from hummingbot.client.config.config_crypt import ETHKeyFileSecretManger  # noqa: E402
from hummingbot.core.gateway.gateway_http_client import GatewayHttpClient  # noqa: E402
from starlette.routing import Match, Route  # noqa: E402

from config import (  # noqa: E402
    refuse_unsafe_deployment,
    runs_on_the_nas,
    settings,
    warn_if_insecure_security_defaults,
)
from database import AsyncDatabaseManager  # noqa: E402
from routers import (  # noqa: E402
    accounts,
    archived_bots,
    backtesting,
    bot_orchestration,
    bot_rate_oracle,
    connectors,
    controllers,
    docker,
    executors,
    gateway,
    gateway_amm,
    gateway_clmm,
    gateway_swap,
    market_data,
    performance,
    portfolio,
    purse,
    scripts,
    storage,
    system,
    trading,
    websocket,
)
from services.accounts_service import AccountsService  # noqa: E402
from services.backtesting_service import BacktestingService  # noqa: E402
from services.bots_orchestrator import BotsOrchestrator  # noqa: E402
from services.docker_service import DockerService  # noqa: E402
from services.executor_service import ExecutorService  # noqa: E402
from services.executor_ws_manager import ExecutorWebSocketManager  # noqa: E402
from services.gateway_amm_service import GatewayAMMService  # noqa: E402
from services.gateway_clmm_service import GatewayCLMMService  # noqa: E402
from services.gateway_service import GatewayService  # noqa: E402
from services.gateway_swap_service import GatewaySwapService  # noqa: E402
from services.market_data_service import MarketDataService  # noqa: E402
from services.self_upgrade import SelfUpgradeService  # noqa: E402
from services.trading_history_service import TradingHistoryService  # noqa: E402
from services.trading_service import TradingService  # noqa: E402
from services.unified_connector_service import UnifiedConnectorService  # noqa: E402
from services.websocket_manager import WebSocketManager  # noqa: E402
from utils.bot_archiver import BotArchiver  # noqa: E402
from utils.core_compatibility import require_core_surface  # noqa: E402
from utils.security import BackendAPISecurity  # noqa: E402
from utils.validation_errors import validation_exception_handler  # noqa: E402

# Set up logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

# Enable info logging for MQTT manager
logging.getLogger('services.mqtt_manager').setLevel(logging.INFO)

# Get settings from Pydantic Settings
username = settings.security.username
password = settings.security.password
debug_mode = settings.security.debug_mode

if debug_mode:
    logging.warning("=" * 60)
    logging.warning("  WARNING: DEBUG MODE IS ENABLED — AUTH IS DISABLED")
    logging.warning("  All API endpoints are accessible without credentials.")
    logging.warning("  DO NOT run this in production!")
    logging.warning("=" * 60)


# Security setup
class _Login(HTTPBasic):
    """FastAPI's Basic login. Debug mode switches the login off, so there a request without a readable one goes on too."""

    async def __call__(self, request: Request) -> HTTPBasicCredentials:
        try:
            return await super().__call__(request)
        except HTTPException:
            if not debug_mode:
                raise
            return HTTPBasicCredentials(username="", password="")  # auth_user lets it pass, with its warning


security = _Login(scheme_name="HTTPBasic")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for the FastAPI application.
    Handles startup and shutdown events.
    """
    # On the NAS nothing starts with the login switched off or with a default password.
    refuse_unsafe_deployment(settings.security)

    # The installed core is unpinned (see pyproject.toml), so check it carries the
    # fields this API reads before anything reads them — the read path substitutes
    # zeros for a missing attribute and logs at DEBUG, which turns a wrong install
    # into silently zeroed accounting rather than a failure.
    require_core_surface()

    # SEC-018: warn loudly if HBOT_API_USERNAME/PASSWORD/CONFIG_PASSWORD are still the insecure defaults
    warn_if_insecure_security_defaults(settings.security)

    # Ensure password verification file exists
    if BackendAPISecurity.new_password_required():
        # Create secrets manager with CONFIG_PASSWORD
        secrets_manager = ETHKeyFileSecretManger(password=settings.security.config_password)
        BackendAPISecurity.store_password_verification(secrets_manager)
        logging.info("Created password verification file for master_account")

    # =========================================================================
    # 1. Infrastructure Setup
    # =========================================================================

    # Initialize the secrets manager and log the master account in BEFORE any Gateway
    # client exists: hummingbot's GatewayHttpClient decrypts its mTLS client key with
    # Security.secrets_manager.password, which stays None until a login. Logging in
    # here (instead of lazily on first connector creation) means the status monitor's
    # very first ping can never hit an uninitialized Security.
    secrets_manager = ETHKeyFileSecretManger(password=settings.security.config_password)
    if not BackendAPISecurity.login_account(account_name="master_account", secrets_manager=secrets_manager):
        raise RuntimeError(
            "CONFIG_PASSWORD does not match the stored password verification file at "
            f"bots/{settings.app.password_verification_path}"
        )

    # Initialize GatewayHttpClient singleton
    from utils.gateway_certs import ensure_gateway_certs
    parsed_gateway_url = urlparse(settings.gateway.url)
    gateway_use_ssl = parsed_gateway_url.scheme == "https"
    # On the NAS this API creates no Gateway certificates and restarts no Gateway, here and further down.
    manages_gateway = not runs_on_the_nas(settings.security)
    if gateway_use_ssl and manages_gateway:
        # SEC-048: generate the shared mTLS cert set up front (idempotent; an existing CA is
        # reused untouched) and mirror the client certs into root_path()/certs, the only place
        # hummingbot's in-process GatewayHttpClient looks. Doing this at startup rather than
        # lazily on Gateway start means the client can always build its SSL context — a missing
        # ca_cert.pem used to raise FileNotFoundError on every single request.
        try:
            ensure_gateway_certs(settings.security.config_password)
        except Exception as e:
            # Non-fatal: the API must boot even if the cert dir isn't writable.
            logging.warning(f"Could not prepare Gateway mTLS certs: {e}")
    gateway_config = GatewayConfigMap(
        gateway_api_host=parsed_gateway_url.hostname or "localhost",
        gateway_api_port=str(parsed_gateway_url.port or 15888),
        gateway_use_ssl=gateway_use_ssl
    )
    GatewayHttpClient.get_instance(gateway_config)
    # Start the Gateway status monitor so Gateway's network connectors (e.g.
    # 'solana-mainnet-beta', and any newly added chain like 'ethereum-unichain') are
    # discovered from /config/chains and registered in AllConnectorSettings. Without
    # it, a Gateway network only lands in AllConnectorSettings lazily, when a connector
    # for it is first constructed; the monitor makes new chains enumerable without
    # first deploying a bot on them, and picks them up when Gateway comes online later.
    # The monitor polls every 2s and logs loudly on every failure, so it is only started
    # once there is a Gateway to poll — see the gateway_service block below, which has the
    # Docker client needed to check. GatewayService.start() starts it when the Gateway
    # comes up later.
    logging.info(f"Initialized GatewayHttpClient with URL: {settings.gateway.url}")

    # Initialize database
    db_manager = AsyncDatabaseManager(settings.database.url)
    # CDX-013: schema is built by versioned alembic migrations, not by this
    # process. Startup only verifies the database is at head and refuses to
    # serve otherwise (MigrationStateError carries the runbook commands).
    await db_manager.verify_schema_at_head()
    logging.info("Database initialized")

    # Read the global quote token (the currency everything is valued in) from conf_client.yml.
    # Prices come from our own ticker pool (MarketDataService), not the legacy RateOracle.
    from utils.file_system import FileSystemUtil
    fs_util = FileSystemUtil()

    quote_token = "USDT"
    try:
        conf_client_path = "credentials/master_account/conf_client.yml"
        config_data = fs_util.read_yaml_file(conf_client_path)
        quote_token = config_data.get("global_token", {}).get("global_token_name", "USDT")
        logging.info(f"Configured global quote token: {quote_token}")
    except FileNotFoundError:
        logging.warning("conf_client.yml not found, defaulting global quote token to USDT")
    except Exception as e:
        logging.warning(f"Error reading conf_client.yml: {e}, defaulting global quote token to USDT")

    # =========================================================================
    # 2. UnifiedConnectorService - Single source of truth for all connectors
    # =========================================================================

    connector_service = UnifiedConnectorService(
        secrets_manager=secrets_manager,
        db_manager=db_manager
    )
    logging.info("UnifiedConnectorService initialized")

    # =========================================================================
    # 3. Services that depend on connector_service
    # =========================================================================

    # MarketDataService - candles, order books, tickers, cross-rate pricing
    market_data_service = MarketDataService(
        connector_service=connector_service,
        quote_token=quote_token,
        cleanup_interval=settings.market_data.cleanup_interval,
        feed_timeout=settings.market_data.feed_timeout,
        ticker_update_interval=settings.market_data.ticker_update_interval,
        ticker_max_age=settings.market_data.ticker_max_age,
        ticker_subscription_ttl=settings.market_data.ticker_subscription_ttl,
        external_price_max_age=settings.market_data.external_price_max_age,
    )
    # Connector trade-volume telemetry resolves rates through the ticker pool instead of the
    # legacy RateOracle singleton.
    connector_service.set_rate_provider(market_data_service)
    logging.info("MarketDataService initialized")

    # TradingService - order placement, positions, trading interfaces
    trading_service = TradingService(
        connector_service=connector_service,
        market_data_service=market_data_service
    )
    logging.info("TradingService initialized")

    # AccountsService - account management, balances, portfolio (simplified)
    accounts_service = AccountsService(
        db_manager=db_manager,
        connector_service=connector_service,
        market_data_service=market_data_service,
        trading_service=trading_service,
        account_update_interval=settings.app.account_update_interval,
        gateway_url=settings.gateway.url
    )
    logging.info("AccountsService initialized")

    # TradingHistoryService - read-only persistence queries for orders/trades/funding
    trading_history_service = TradingHistoryService(db_manager=db_manager)
    logging.info("TradingHistoryService initialized")

    # Gateway CLMM/swap persistence - the /gateway/clmm/* and /gateway/swap* routes
    # read and write their history through these instead of owning sessions themselves
    gateway_amm_service = GatewayAMMService(db_manager=db_manager)
    gateway_clmm_service = GatewayCLMMService(db_manager=db_manager)
    gateway_swap_service = GatewaySwapService(db_manager=db_manager)
    logging.info("GatewayCLMMService and GatewaySwapService initialized")

    # =========================================================================
    # 4. ExecutorService - depends on TradingService (NO circular dependency)
    # =========================================================================

    executor_service = ExecutorService(
        trading_service=trading_service,
        db_manager=db_manager,
        default_account="master_account",
        update_interval=1.0,
        max_retries=10,
        performance_snapshot_interval=settings.performance.executor_snapshot_interval,
        performance_retention_days=settings.performance.retention_days
    )
    logging.info("ExecutorService initialized")

    # =========================================================================
    # 5. Other Services
    # =========================================================================

    bots_orchestrator = BotsOrchestrator(
        broker_host=settings.broker.host,
        broker_port=settings.broker.port,
        broker_username=settings.broker.username,
        broker_password=settings.broker.password,
        db_manager=db_manager,
        performance_dump_interval=settings.broker.performance_dump_interval,
        connector_service=connector_service
    )

    backtesting_service = BacktestingService()
    docker_service = DockerService(db_manager=db_manager)
    gateway_service = GatewayService()
    # If a secured Gateway is already running but this API lost the shared mTLS certs (e.g. the
    # API container was recreated without the persisted bots/ mount), regenerate the cert set and
    # restart the Gateway so it loads a matching server cert. Non-fatal: the API must still boot
    # even when Docker is unavailable or the Gateway is simply not running.
    if gateway_use_ssl and manages_gateway:
        try:
            reconcile = gateway_service.reconcile_certs()
            if reconcile.get("action") != "none":
                logging.info(f"Gateway cert reconciliation: {reconcile.get('message')}")
        except Exception as e:
            logging.warning(f"Gateway cert reconciliation skipped: {e}")

    # Start the Gateway status monitor only when there is a Gateway to poll. Gating on the
    # container itself (rather than on cert presence, which is now always true) keeps the 2s
    # poll loop from spamming errors for the many deployments that never run a Gateway.
    # Plain-HTTP setups may point at a Gateway this API doesn't manage, so keep polling there.
    try:
        gateway_is_running = gateway_service.is_running()
    except Exception as e:
        logging.warning(f"Could not determine Gateway container state: {e}")
        gateway_is_running = False
    if not gateway_use_ssl or gateway_is_running:
        GatewayHttpClient.get_instance().start_monitor()
    else:
        logging.info("Gateway container not running; status monitor deferred until it is started")

    # An upgrade started by the *previous* API process outlives it: the helper container
    # that ran `docker compose up` is still on the box with its exit code and logs, and
    # this process is the new container it created. Collect that record now, before
    # anything can ask for it, and remove the helper so the next preflight is not blocked
    # by its own predecessor. Never raises (FEAT-122).
    self_upgrade_service = SelfUpgradeService(
        docker_service=docker_service,
        executor_service=executor_service,
        bots_orchestrator=bots_orchestrator,
    )
    self_upgrade_service.collect_on_boot()

    bot_archiver = BotArchiver(
        settings.aws.api_key,
        settings.aws.secret_key,
        settings.aws.s3_default_bucket_name
    )

    # =========================================================================
    # 6. Start services
    # =========================================================================

    # Initialize all trading connectors FIRST (before any service that might use them)
    # This ensures OrdersRecorder is properly attached before any concurrent access
    logging.info("Initializing all trading connectors...")
    await connector_service.initialize_all_trading_connectors()

    # Reconcile persisted active orders against the exchange (e.g. after an API
    # restart/crash that lost in-memory references). Confirmed-closed orders are
    # marked terminal; still-open orders are re-tracked so they stay cancelable.
    # Runs after connectors reload their persisted in-flight orders.
    await connector_service.reconcile_active_orders()

    bots_orchestrator.start()
    market_data_service.start()
    await market_data_service.warmup_tickers()
    executor_service.start()
    await executor_service.cleanup_orphaned_executors()
    await executor_service.recover_positions_from_db()
    accounts_service.start()

    # =========================================================================
    # 7. Store services in app state
    # =========================================================================

    app.state.db_manager = db_manager
    app.state.connector_service = connector_service
    app.state.market_data_service = market_data_service
    app.state.trading_service = trading_service
    app.state.accounts_service = accounts_service
    app.state.trading_history_service = trading_history_service
    app.state.gateway_amm_service = gateway_amm_service
    app.state.gateway_clmm_service = gateway_clmm_service
    app.state.gateway_swap_service = gateway_swap_service
    app.state.executor_service = executor_service
    websocket_manager = WebSocketManager(market_data_service)
    app.state.websocket_manager = websocket_manager

    app.state.backtesting_service = backtesting_service
    app.state.bots_orchestrator = bots_orchestrator
    app.state.docker_service = docker_service
    app.state.self_upgrade_service = self_upgrade_service
    app.state.gateway_service = gateway_service
    app.state.bot_archiver = bot_archiver

    # WebSocket manager for executor streaming
    executor_ws_manager = ExecutorWebSocketManager(executor_service, market_data_service, bots_orchestrator)
    app.state.executor_ws_manager = executor_ws_manager

    logging.info("All services started successfully")

    yield

    # =========================================================================
    # Shutdown services
    # =========================================================================

    logging.info("Shutting down services...")

    websocket_manager.shutdown()
    await executor_ws_manager.shutdown()
    await bots_orchestrator.stop()
    await accounts_service.stop()
    await executor_service.stop()
    market_data_service.stop()
    await connector_service.stop_all()
    GatewayHttpClient.get_instance().stop_monitor()
    docker_service.cleanup()
    await db_manager.close()

    logging.info("All services stopped")

# Initialize FastAPI with metadata and lifespan
app = FastAPI(
    title="Hummingbot API",
    description="API for managing Hummingbot trading instances",
    version=VERSION,
    lifespan=lifespan,
    redirect_slashes=False,
    # The documentation and the schema carry no login of their own, so they exist only in debug mode.
    docs_url="/docs" if debug_mode else None,
    redoc_url="/redoc" if debug_mode else None,
    openapi_url="/openapi.json" if debug_mode else None,
)

# Add CORS middleware (SEC-019). Origins are restricted by default: a wildcard origin must not be
# combined with allow_credentials=True. Trusted origins are configured via CORS_ALLOW_ORIGINS /
# CORS_ALLOW_ORIGIN_REGEX (see config.CORSSettings); the default only allows localhost origins.
app.add_middleware(
    CORSMiddleware,
    # NonKYC lockdown: CORSSettings defaults to the Dashboard (:8501) + Dozzle (:8080) local
    # origins with the permissive localhost regex disabled (see config.CORSSettings). Operators can
    # still widen this via CORS_ALLOW_ORIGINS / CORS_ALLOW_ORIGIN_REGEX.
    allow_origins=settings.cors.allow_origins,
    allow_origin_regex=settings.cors.allow_origin_regex or None,
    allow_credentials=settings.cors.allow_credentials,
    allow_methods=settings.cors.allow_methods,
    allow_headers=settings.cors.allow_headers,
)

# Compress responses for clients that send Accept-Encoding: gzip. These payloads are highly
# repetitive JSON and compress ~14x; small responses are left alone via minimum_size.
app.add_middleware(GZipMiddleware, minimum_size=1000)

# ---------------------------------------------------------------------------
# Rate Limiting Middleware
# ---------------------------------------------------------------------------
import time as _time


class SimpleRateLimiter:
    """In-memory rate limiter: so many requests for each key in any 60 seconds."""

    def __init__(self, default_rpm: int = 120, trading_rpm: int = 30):
        self._default_rpm = default_rpm
        self._trading_rpm = trading_rpm
        self._requests: dict[str, list[float]] = {}
        self._last_sweep = _time.monotonic()

    def check(self, key: str, limit: int = None) -> bool:
        now = _time.monotonic()  # a corrected system clock must not keep a counter full
        rpm = limit or self._default_rpm
        # Once a minute, drop every counter whose last request is older than the window
        if now - self._last_sweep >= 60:
            self._requests = {k: times for k, times in self._requests.items() if now - times[-1] < 60}
            self._last_sweep = now
        # Prune entries older than 60 seconds
        window = [t for t in self._requests.get(key, []) if now - t < 60]
        allowed = len(window) < rpm
        if allowed:
            window.append(now)
        self._requests[key] = window
        return allowed


_rate_limiter = SimpleRateLimiter(default_rpm=120, trading_rpm=30)

# All placing of orders counts together, and so does all cancelling, whichever account, connector or order it names.
# A new executor places its orders from this process, so it is counted with them.
_ORDER_COUNTERS = {
    ("POST", "/trading/orders"): "place orders",
    ("POST", "/executors/"): "place orders",
    ("POST", "/trading/{account_name}/{connector_name}/orders/{client_order_id}/cancel"): "cancel orders",
}


def _rate_limit_counter(scope) -> tuple[str, int]:
    """The counter a request belongs to and its limit for each minute.

    That is the template of its route and not its path, so an id in the path does not open a counter of its own.
    Every path without a route shares one counter.
    """
    counter = "no route"
    for route in _http_routes:
        match, _ = route.matches(scope)
        if match == Match.FULL:
            shared = _ORDER_COUNTERS.get((scope["method"], route.path))
            return (shared, 30) if shared else (route.path, 120)
        if match == Match.PARTIAL and counter == "no route":  # the path fits, the method does not
            counter = route.path
    return counter, 120


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    client_ip = request.client.host if request.client else "unknown"
    counter, limit = _rate_limit_counter(request.scope)

    if not _rate_limiter.check(f"{client_ip}:{counter}", limit):
        return JSONResponse(
            status_code=429,
            content={"detail": "Rate limit exceeded. Try again in a minute."}
        )
    return await call_next(request)



app.add_exception_handler(RequestValidationError, validation_exception_handler)

logfire.configure(send_to_logfire="if-token-present", environment=settings.app.logfire_environment,
                  service_name="hummingbot-api")
logfire.instrument_fastapi(app)


def auth_user(
        credentials: Annotated[HTTPBasicCredentials, Depends(security)],
):
    """Authenticate user using HTTP Basic Auth"""
    current_username_bytes = credentials.username.encode("utf8")
    correct_username_bytes = f"{username}".encode("utf8")
    is_correct_username = secrets.compare_digest(
        current_username_bytes, correct_username_bytes
    )
    current_password_bytes = credentials.password.encode("utf8")
    correct_password_bytes = f"{password}".encode("utf8")
    is_correct_password = secrets.compare_digest(
        current_password_bytes, correct_password_bytes
    )
    if not (is_correct_username and is_correct_password):
        # NonKYC debug mode: when explicitly enabled, bypass auth but warn loudly so an
        # accidentally-enabled debug deployment is obvious in the logs. Defaults to False.
        if debug_mode:
            logging.warning(
                "DEBUG MODE: bypassing authentication for request with invalid credentials "
                f"(username={credentials.username!r})"
            )
            return credentials.username
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Basic"},
        )

    return credentials.username


# All routers with HTTP routes, in the order in which a request is matched. The rate limiter reads this list too: FastAPI
# keeps an included router as one entry in app.routes, which does not show the routes in it.
_http_routers = (
    docker.router,
    gateway.router,
    accounts.router,
    connectors.router,
    portfolio.router,
    trading.router,
    gateway_swap.router,
    gateway_clmm.router,
    gateway_amm.router,
    bot_orchestration.router,
    purse.router,
    controllers.router,
    scripts.router,
    market_data.router,
    bot_rate_oracle.router,
    performance.router,
    backtesting.router,
    archived_bots.router,
    storage.router,
    system.router,
    executors.router,
)

# Include all routers with authentication
for _router in _http_routers:
    app.include_router(_router, dependencies=[Depends(auth_user)])

# WebSocket router (handles its own auth)
app.include_router(websocket.router)


@app.get("/", dependencies=[Depends(auth_user)])
async def root():
    """API root endpoint returning basic information."""
    return {
        "name": "Hummingbot API",
        "version": VERSION,
        "status": "running",
    }


@app.get("/health", dependencies=[Depends(auth_user)])
async def health_check():
    """Health check endpoint for container orchestration and monitoring.

    Returns component status for: API, database, MQTT broker.
    Needs the login like every other page. For the container's own check, which has no password,
    the 401 is the sign of life.
    """
    from sqlalchemy import text
    from starlette.responses import JSONResponse

    health = {
        "status": "healthy",
        "components": {}
    }

    # Check database
    try:
        db_manager = app.state.db_manager
        async with db_manager.session() as session:
            await session.execute(text("SELECT 1"))
        health["components"]["database"] = {"status": "healthy"}
    except Exception as e:
        health["status"] = "degraded"
        health["components"]["database"] = {"status": "unhealthy", "error": str(e)}

    # Check MQTT broker
    try:
        orchestrator = app.state.bots_orchestrator
        if orchestrator and orchestrator.mqtt_manager:
            mqtt_connected = orchestrator.mqtt_manager.is_connected
            health["components"]["mqtt"] = {
                "status": "healthy" if mqtt_connected else "unhealthy"
            }
        else:
            health["components"]["mqtt"] = {"status": "not_initialized"}
    except Exception as e:
        health["components"]["mqtt"] = {"status": "unknown", "error": str(e)}

    # Check connector service
    try:
        connector_service = app.state.connector_service
        health["components"]["connector_service"] = {
            "status": "healthy" if connector_service else "not_initialized"
        }
    except Exception as e:
        health["components"]["connector_service"] = {"status": "unknown", "error": str(e)}

    status_code = 200 if health["status"] == "healthy" else 503
    return JSONResponse(content=health, status_code=status_code)


# What the rate limiter counts by. Built last, so that the routes above are in it.
_http_routes = [
    route for route in (*(r for router in _http_routers for r in router.routes), *app.routes) if isinstance(route, Route)
]
