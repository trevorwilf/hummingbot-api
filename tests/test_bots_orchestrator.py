"""Tests for Fix 5: BotsOrchestrator container filter."""
import os

import pytest
from unittest.mock import MagicMock
from services.bots_orchestrator import BotsOrchestrator


class TestContainerFilter:
    """Verify the container filter matches expected image patterns."""

    @pytest.fixture
    def make_container(self):
        """Factory for mock containers with specific image tags."""
        def _make(image_tag):
            container = MagicMock()
            container.image.tags = [image_tag]
            container.status = "running"
            return container
        return _make

    def test_method_name_typo_fixed(self):
        """The old typo 'fiter' should no longer exist."""
        assert not hasattr(BotsOrchestrator, "hummingbot_containers_fiter"), (
            "Old typo method 'hummingbot_containers_fiter' still exists"
        )
        assert hasattr(BotsOrchestrator, "hummingbot_containers_filter"), (
            "Corrected method 'hummingbot_containers_filter' not found"
        )

    def test_matches_registry_prefixed_image(self, make_container):
        """Should match hummingbot/hummingbot:latest."""
        container = make_container("hummingbot/hummingbot:latest")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is True

    def test_matches_nonkyc_custom_image(self, make_container):
        """Should match hummingbot-nonkyc:latest."""
        container = make_container("hummingbot-nonkyc:latest")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is True

    def test_matches_bare_hummingbot_image(self, make_container):
        """Should match hummingbot:latest."""
        container = make_container("hummingbot:latest")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is True

    def test_matches_versioned_image(self, make_container):
        """Should match hummingbot/hummingbot:v1.28.0."""
        container = make_container("hummingbot/hummingbot:v1.28.0")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is True

    COMMIT = "0123456789abcdef0123456789abcdef01234567"

    @pytest.mark.parametrize("tags", [
        [f"hummingbot-nonkyc:{COMMIT}"],
        ["backup:1", f"hummingbot-nonkyc:{COMMIT}"],
        ["hummingbot/hummingbot:latest", "own-name:1"],
    ], ids=["a_commit", "not_the_first_name", "an_old_name_and_another"])
    def test_matches_the_old_and_the_new_names(self, make_container, tags):
        """API-3.1: a bot's image is named after its commit. An image that has several names has them in any order."""
        container = make_container(None)
        container.image.tags = tags
        assert BotsOrchestrator.hummingbot_containers_filter(container) is True

    @pytest.mark.parametrize("tag", [
        f"hummingbot-api-nonkyc:{COMMIT}", "hummingbot/hummingbot-api:latest", f"not-hummingbot-nonkyc:{COMMIT}"])
    def test_rejects_the_api_and_look_alikes(self, make_container, tag):
        """The API runs on the same machine, and a bot can be stopped and removed."""
        assert BotsOrchestrator.hummingbot_containers_filter(make_container(tag)) is False

    def test_rejects_unrelated_image(self, make_container):
        """Should NOT match unrelated images."""
        container = make_container("postgres:16")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is False

    def test_rejects_emqx_image(self, make_container):
        """Should NOT match EMQX broker."""
        container = make_container("emqx:5")
        assert BotsOrchestrator.hummingbot_containers_filter(container) is False

    def test_handles_no_tags_gracefully(self):
        """Container with no image tags should not crash."""
        container = MagicMock()
        container.image.tags = []
        container.image.__str__ = lambda self: "sha256:abc123"
        result = BotsOrchestrator.hummingbot_containers_filter(container)
        assert result is False


class TestCrossStackScoping:
    """Multiple stacks (hummingbot, hummingbot_us) share ONE Docker daemon: discovery
    by image name alone adopted the other stack's bots, which then sat at "stopped"
    forever (their MQTT goes to the other stack's broker). Discovery must ignore
    containers labeled com.docker.compose.project=<another stack> (2026-07-13)."""

    @staticmethod
    def _make_container(name, image_tag="hummingbot/hummingbot:latest", project=None):
        container = MagicMock()
        container.name = name
        container.image.tags = [image_tag]
        container.status = "running"
        container.labels = {} if project is None else {"com.docker.compose.project": project}
        return container

    def _orchestrator(self, compose_project, containers):
        orch = BotsOrchestrator.__new__(BotsOrchestrator)
        orch._compose_project = compose_project
        orch.docker_client = MagicMock()
        orch.docker_client.containers.list.return_value = containers
        return orch

    def test_foreign_project_bot_is_excluded(self):
        containers = [
            self._make_container("OUR_BOT", project="hummingbot"),
            self._make_container("KRAKEN_LADDER_V1", project="hummingbot_us"),
        ]
        orch = self._orchestrator("hummingbot", containers)
        assert orch._sync_get_active_containers() == ["OUR_BOT"]

    def test_own_project_bot_is_included(self):
        orch = self._orchestrator(
            "hummingbot_us", [self._make_container("KRAKEN_LADDER_V1", project="hummingbot_us")])
        assert orch._sync_get_active_containers() == ["KRAKEN_LADDER_V1"]

    def test_unlabeled_bot_stays_visible(self):
        # Manual runs / deploys from before label grafting keep legacy visibility.
        orch = self._orchestrator("hummingbot", [self._make_container("LEGACY_BOT")])
        assert orch._sync_get_active_containers() == ["LEGACY_BOT"]

    def test_no_project_configured_keeps_legacy_include_all(self):
        containers = [
            self._make_container("A", project="hummingbot"),
            self._make_container("B", project="hummingbot_us"),
            self._make_container("C"),
        ]
        orch = self._orchestrator("", containers)
        assert orch._sync_get_active_containers() == ["A", "B", "C"]

    def test_non_hummingbot_images_still_rejected(self):
        containers = [
            self._make_container("emqx", image_tag="emqx:5", project="hummingbot"),
            self._make_container("OUR_BOT", project="hummingbot"),
        ]
        orch = self._orchestrator("hummingbot", containers)
        assert orch._sync_get_active_containers() == ["OUR_BOT"]

    @pytest.mark.parametrize("bots_path_is_set", [True, False], ids=["bots_path", "working_directory"])
    def test_a_bot_whose_image_lost_its_tag_is_known_by_its_folder(self, tmp_path, monkeypatch, bots_path_is_set):
        """Every running bot loses its tag when its image is built again. The folder that this API has
        for its own instance is mounted in it. The label of another stack still excludes it, and so
        does the folder of an instance of the same name in another installation."""
        host = os.path.abspath("/volume1/hb") if bots_path_is_set else str(tmp_path)
        monkeypatch.chdir(tmp_path)
        if bots_path_is_set:
            monkeypatch.setenv("BOTS_PATH", host)
        else:
            monkeypatch.delenv("BOTS_PATH", raising=False)
        containers = [
            self._make_container("OUR_BOT", project="hummingbot"),
            self._make_container("KRAKEN_LADDER_V1", project="hummingbot_us"),
            self._make_container("some-database", project="hummingbot"),
            self._make_container("BOT", project="hummingbot"),
            self._make_container("THEIR_BOT"),
        ]
        folders = [(host, "OUR_BOT"), (host, "KRAKEN_LADDER_V1"), None, (host, "OUR_BOT"),
                   (os.path.abspath("/volume2/hb"), "THEIR_BOT")]
        for container, folder in zip(containers, folders):
            container.image.tags = []
            container.attrs = {"Mounts": [{"Type": "volume", "Destination": "/data"}]}
            if folder:
                container.attrs["Mounts"].append({
                    "Type": "bind", "Destination": "/home/hummingbot/conf",
                    "Source": os.path.join(folder[0], "bots", "instances", folder[1], "conf")})
        orch = self._orchestrator("hummingbot", containers)
        assert orch._sync_get_active_containers() == ["OUR_BOT"]

    @pytest.mark.parametrize("tags", [["postgres:16"], []], ids=["another_image", "no_tag"])
    def test_an_old_folder_does_not_make_a_bot_of_another_container(self, tmp_path, monkeypatch, tags):
        """The cleanup of exited containers leaves their folders, and the name is free again."""
        monkeypatch.chdir(tmp_path)
        (tmp_path / "bots" / "instances" / "OLD_BOT").mkdir(parents=True)
        container = self._make_container("OLD_BOT")
        container.image.tags = tags
        container.attrs = {"Mounts": [{"Type": "bind", "Source": "/volume1/db", "Destination": "/data"}]}
        orch = self._orchestrator("hummingbot", [container])
        assert orch._sync_get_active_containers() == []

    def test_labels_access_failure_is_not_fatal(self):
        broken = self._make_container("WEIRD_BOT", project="hummingbot")
        type(broken).labels = property(lambda self: (_ for _ in ()).throw(RuntimeError("boom")))
        orch = self._orchestrator("hummingbot", [broken])
        assert orch._sync_get_active_containers() == ["WEIRD_BOT"]
