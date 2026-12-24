"""Shows that the engine installed here is the expected build of the owner's fork and that its NonKYC connector loads.

scripts/build_image.sh runs it in the finished image, in a container without a network:

    python scripts/check_engine.py <version>
"""
import importlib
import pkgutil
import sys
from importlib.machinery import EXTENSION_SUFFIXES
from importlib.metadata import version

CONNECTOR = "hummingbot.connector.exchange.nonkyc"


def load_connector() -> list[str]:
    """Import every module of the connector. Returns the compiled modules of the engine that are loaded with it."""
    package = importlib.import_module(CONNECTOR)
    for module in pkgutil.iter_modules(package.__path__):
        importlib.import_module(f"{CONNECTOR}.{module.name}")
    return sorted(
        name for name, module in list(sys.modules.items())
        if name.startswith("hummingbot.") and (getattr(module, "__file__", None) or "").endswith(tuple(EXTENSION_SUFFIXES))
    )


def main(expected: str) -> None:
    installed = version("hummingbot")
    if installed != expected:
        sys.exit(f"The engine is hummingbot {installed}, not {expected}.")
    compiled = load_connector()
    if not compiled:
        sys.exit("The NonKYC connector loaded without a compiled module of the engine.")
    print(f"hummingbot {installed}: the NonKYC connector loads, with {len(compiled)} compiled modules.")


if __name__ == "__main__":
    main(*sys.argv[1:])
