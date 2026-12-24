"""Refuse to start on the public hummingbot engine.

This API runs on the owner's fork of the engine, which carries the NonKYC connector. The
public package on PyPI has the same name and does not carry it, so an image can be built
with the wrong one.

Nothing complains when that happens. ``_persist_executor_completed`` reads the executor's
figures inside a broad ``except Exception`` that logs at DEBUG and substitutes zeros, so a
missing attribute does not fail — it books every executor's pnl, fees, filled amount and
volume as 0 and says nothing. The order recorder reads the exchange's trade id with a
default. A whole deployment of silently wrong records is a worse outcome than not booting,
so this check turns that into a startup error naming what is missing.
"""
from typing import List, Optional, Tuple

_EXECUTOR_INFO = "hummingbot.strategy_v2.models.executors_info:ExecutorInfo"

# (import path, attribute, what it is for); without an attribute the import alone counts.
#
# Short on purpose. The image contains one exact build of the owner's engine, locked by its
# hash, and the whole test suite runs against that build, so an engine that lacks some other
# name this API reads cannot occur. What can occur is an image built with the public engine
# from PyPI, and these few names are enough to notice that.
REQUIRED_CORE_SURFACE: List[Tuple[str, Optional[str], str]] = [
    ("hummingbot.connector.exchange.nonkyc.nonkyc_exchange:NonkycExchange", None, "the connector the ladders trade on"),
    ("hummingbot.core.event.events:OrderFilledEvent", "exchange_trade_id", "the identity that records a fill exactly once"),
    (_EXECUTOR_INFO, "net_pnl_quote", "an executor's pnl"),
    (_EXECUTOR_INFO, "net_pnl_pct", "an executor's pnl in percent"),
    (_EXECUTOR_INFO, "cum_fees_quote", "an executor's fees"),
    (_EXECUTOR_INFO, "filled_amount_quote", "an executor's traded volume"),
]


def _resolve(path: str):
    module_path, _, name = path.partition(":")
    module = __import__(module_path, fromlist=[name])
    return getattr(module, name)


def _carries(owner, attribute: str) -> bool:
    fields = getattr(owner, "model_fields", None)
    if fields is not None:
        return attribute in fields
    return hasattr(owner, attribute)


def require_core_surface() -> None:
    """Raise if the installed hummingbot is missing anything on the list above."""
    missing = []
    for path, attribute, purpose in REQUIRED_CORE_SURFACE:
        try:
            owner = _resolve(path)
        except (ImportError, AttributeError) as e:
            problem = f"  - {path} could not be imported ({e})"
            if problem not in missing:
                missing.append(problem)
            continue
        if attribute is not None and not _carries(owner, attribute):
            missing.append(f"  - {path}.{attribute} — {purpose}")

    if missing:
        import hummingbot

        raise RuntimeError(
            "The installed hummingbot core is older than this API requires. Missing:\n"
            + "\n".join(missing)
            + f"\n\nInstalled hummingbot: {getattr(hummingbot, '__version__', 'unknown')}. "
            "Install a core that carries these fields (see pyproject.toml) and rebuild. "
            "Starting anyway would record fills, fees, pnl and volume wrongly or not at all."
        )
