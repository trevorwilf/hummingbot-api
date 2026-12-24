"""The VPN container and the container of a new bot, for a test that deploys with a MagicMock as its Docker client.

A deployment refuses without a VPN container that runs, and it reads the new container back after its start. The tests
of those two rules are in ``test_bot_behind_the_vpn.py`` and have a client of their own; here both simply work.
"""
from unittest.mock import MagicMock

VPN_NAME = "stack-vpn"  # the one that DOCKER_BOT_NETWORK_MODE names in the conftest.py of the repository
VPN_ID = "5e" * 32


def with_vpn(client, on_create=None):
    """Put the VPN container into ``client`` and let it create bots. ``on_create`` gets what the bot is created with, at
    that moment. Every other container is still the test's own answer.

    A new bot shows its network only when it is read back after its start. So a deployment that reports success has
    done both, in that order."""
    vpn = MagicMock(id=VPN_ID, attrs={"State": {"Status": "running"}})
    vpn.name = VPN_NAME
    others = client.containers.get

    def get(name):
        return vpn if name in (VPN_NAME, VPN_ID) else others(name)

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
