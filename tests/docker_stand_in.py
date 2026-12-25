"""The VPN container, the API's own container and the container of a new bot, for a test that deploys with a MagicMock as its
Docker client.

A deployment refuses without a VPN container that runs and in whose network the API itself is, and it reads the new container
back after its start. The tests of these rules are in ``test_bot_behind_the_vpn.py`` and have a client of their own; here they
simply hold.
"""
from unittest.mock import MagicMock

from services import docker_service

VPN_NAME = "stack-vpn"  # the one that DOCKER_BOT_NETWORK_MODE names in the conftest.py of the repository
VPN_ID = "5e" * 32
API_ID = "a1" * 32


def with_vpn(client, on_create=None, api_mounts=None):
    """Put the VPN container and the one of the API into ``client`` and let it create bots. ``on_create`` gets what the bot is
    created with, at that moment. Without ``api_mounts`` the mounts of the API cannot be read. Every other container is still
    the test's own answer.

    A new bot shows its network only when it is read back after its start. So a deployment that reports success has
    done both, in that order."""
    vpn = MagicMock(id=VPN_ID, attrs={"State": {"Status": "running"}})
    vpn.name = VPN_NAME
    api = MagicMock(id=API_ID, attrs={"HostConfig": {"NetworkMode": f"container:{VPN_ID}"}})
    if api_mounts is not None:
        api.attrs["Mounts"] = api_mounts
    others = client.containers.get

    def get(name):
        if name in (VPN_NAME, VPN_ID):
            return vpn
        return api if name == docker_service._self_container_id() else others(name)

    def create(**kwargs):
        if on_create is not None:
            on_create(**kwargs)
        bot = MagicMock(attrs={})

        def reload():
            if bot.start.called:
                bot.attrs = {"State": {"Status": "running"}, "HostConfig": {"NetworkMode": kwargs["network_mode"]}}

        bot.reload.side_effect = reload
        return bot

    client.containers.get = MagicMock(side_effect=get)
    client.containers.create = MagicMock(side_effect=create)
    client.containers.run = MagicMock(side_effect=AssertionError("containers.run() pulls an image that is not there"))
    return client
