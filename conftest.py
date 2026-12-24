"""The tests of both folders run with a throwaway login, and never with what this machine has configured for the API.

config.py reads the settings once, when it is first imported, and main.py keeps the login it found there. A fixture would come
too late for both, so the settings are made here: pytest loads this file before it imports any test.
"""
import os
import tempfile

import dotenv
import pytest

OWN_LOGIN = ("own-user", "own-login-word")

# The settings that carry a login, a key or an address, by their own names and as a whole section (HBOT_SECURITY and so on).
# LOGFIRE_TOKEN is not one of config.py's: main.py starts logfire, which sends to its service as soon as it finds a token.
# DOCKER_BOT_ is not either: docker_service.py reads the network and the image of a new bot itself, and refuses without them.
for _name in list(os.environ):
    if _name.upper().startswith(("HBOT_API_", "HBOT_SECURITY", "BROKER_", "HBOT_BROKER", "DATABASE_", "HBOT_DATABASE",
                                 "AWS_", "HBOT_AWS", "GATEWAY_", "HBOT_GATEWAY", "CORS_", "HBOT_CORS", "LOGFIRE_TOKEN",
                                 "DOCKER_BOT_")):
        del os.environ[_name]
os.environ.update({
    "HBOT_API_USERNAME": OWN_LOGIN[0],
    "HBOT_API_PASSWORD": OWN_LOGIN[1],
    "HBOT_API_CONFIG_PASSWORD": "own-config-word",
    "DOCKER_BOT_NETWORK_MODE": "container:stack-vpn",
    "DOCKER_BOT_IMAGE": "hummingbot/hummingbot:v2.9",
})

# A .env file is not read either. main.py loads it each time it is run, config.py takes the one in the current folder.
dotenv.load_dotenv = lambda *args, **kwargs: False
_folder = os.getcwd()
with tempfile.TemporaryDirectory() as _empty:
    os.chdir(_empty)
    try:
        import config  # noqa: E402,F401
    finally:
        os.chdir(_folder)


@pytest.fixture
def own_login():
    """The login that the application itself read from the settings above: (user name, password). Nothing is replaced in it,
    so an application that takes its login from anywhere else refuses this one."""
    return OWN_LOGIN
