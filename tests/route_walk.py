"""Walk every route of an application, those of included routers and mounted applications as well.

FastAPI keeps an included router as one entry in ``app.routes``. That entry has no path, and the routes behind it are
only found through the router it holds. An entry of a kind that is not known here fails the walk: a route that cannot be
seen must not pass for one that is protected.
"""
import re
from dataclasses import dataclass

from fastapi.testclient import TestClient
from starlette.routing import Mount, Route, Router, WebSocketRoute
from starlette.testclient import WebSocketDenialResponse

WEBSOCKET = "WEBSOCKET"


@dataclass(frozen=True)
class FoundRoute:
    method: str  # or WEBSOCKET
    path: str  # the template, with the prefixes it was included under

    @property
    def url(self) -> str:
        """A path that this template matches; "1" fits every kind of parameter in use."""
        return re.sub(r"\{[^}]+\}", "1", self.path)


def walk_routes(app) -> list[FoundRoute]:
    return list(_walk(app.routes, "", (app.router,)))


def _walk(routes, prefix, parents):
    for entry in routes:
        if isinstance(entry, WebSocketRoute):
            yield FoundRoute(WEBSOCKET, prefix + entry.path)
        elif isinstance(entry, Route):
            for method in sorted(entry.methods or ("GET",)):
                yield FoundRoute(method, prefix + entry.path)
        elif isinstance(entry, Mount):
            if entry.routes:
                yield from _walk(entry.routes, prefix + entry.path, parents)
            else:  # a folder of files, or an application that does not tell its routes
                yield FoundRoute("GET", prefix + entry.path + "/")
        else:
            router, include_prefix = _included_router(entry, parents)
            yield from _walk(router.routes, prefix + include_prefix, (*parents, router))


def _attributes(obj) -> dict:
    names = set(getattr(obj, "__dict__", {}))
    for cls in type(obj).__mro__:
        slots = cls.__dict__.get("__slots__", ())
        names.update([slots] if isinstance(slots, str) else slots)
    return {name: getattr(obj, name) for name in sorted(names) if hasattr(obj, name)}


def describe(entry) -> str:
    """What an entry holds, for the message of a failed test."""
    def short(value):
        return repr(value) if isinstance(value, (str, int, type(None))) else f"<{type(value).__name__}>"

    lines = [f"{type(entry).__module__}.{type(entry).__qualname__}"]
    for name, value in _attributes(entry).items():
        inner = "" if isinstance(value, Router) else ", ".join(f"{n}={short(v)}" for n, v in _attributes(value).items())
        lines.append(f"  {name}={short(value)} {inner}")
    return "\n".join(lines)


def _included_router(entry, parents):
    """The router behind an entry that include_router() made, and the prefix it was included with."""
    attributes = _attributes(entry)
    routers = {
        id(value): value for value in attributes.values()
        if isinstance(value, Router) and not any(value is parent for parent in parents)
    }
    # The prefix is on the entry itself or on an object that it holds. The router's own prefix is in its paths already.
    holders = [attributes, *(_attributes(value) for value in attributes.values() if not isinstance(value, Router))]
    prefixes = {holder["prefix"] for holder in holders if isinstance(holder.get("prefix"), str)}
    assert len(routers) == 1 and len(prefixes) <= 1, f"the walk cannot look into this entry:\n{describe(entry)}"
    return next(iter(routers.values())), next(iter(prefixes), "")


def answers(app, headers=None) -> dict[FoundRoute, object]:
    """Ask every route once. The answer is a status; "accepted" for a websocket that was opened, or the name of the
    error for one that was neither opened nor refused with a status."""
    client = TestClient(app, raise_server_exceptions=False, follow_redirects=False)
    result = {}
    for route in walk_routes(app):
        if route.method == WEBSOCKET:
            result[route] = _handshake(client, route.url, headers)
        else:
            result[route] = client.request(route.method, route.url, headers=headers).status_code
    return result


def _handshake(client, url, headers):
    accepted = False
    try:
        with client.websocket_connect(url, headers=dict(headers or {})):
            accepted = True
    except WebSocketDenialResponse as refusal:
        return refusal.status_code
    except Exception as error:
        if not accepted:
            return type(error).__name__
    return "accepted"
