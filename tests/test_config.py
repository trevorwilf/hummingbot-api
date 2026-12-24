"""Tests for Fix 3: SecuritySettings env_prefix safety, and for the refusal of an unsafe start on the NAS."""
import json
import logging
import os
import pytest
from unittest.mock import patch


class TestSecuritySettingsEnvPrefix:
    """Verify SecuritySettings handles environment variables safely."""

    def test_explicit_env_vars_still_work(self):
        """The names of the owner's stack file, HBOT_API_..., configure the login."""
        with patch.dict(os.environ, {
            "HBOT_API_USERNAME": "testuser",
            "HBOT_API_PASSWORD": "testpass",
            "HBOT_API_CONFIG_PASSWORD": "secret123",
        }, clear=False):
            # Re-import to pick up new env
            from config import SecuritySettings
            settings = SecuritySettings()
            assert settings.username == "testuser"
            assert settings.password == "testpass"
            assert settings.config_password == "secret123"

    def test_bare_names_do_not_configure_the_login(self):
        """Upstream's names without the prefix count for nothing. USERNAME is set by Windows itself."""
        with patch.dict(os.environ, {
            "HBOT_API_USERNAME": "testuser",
            "HBOT_API_PASSWORD": "testpass",
            "HBOT_API_CONFIG_PASSWORD": "secret123",
            "USERNAME": "somebody",
            "PASSWORD": "bare",
            "CONFIG_PASSWORD": "bare",
        }, clear=False):
            from config import SecuritySettings
            settings = SecuritySettings()
            assert (settings.username, settings.password, settings.config_password) == ("testuser", "testpass", "secret123")

            for name in ("HBOT_API_USERNAME", "HBOT_API_PASSWORD", "HBOT_API_CONFIG_PASSWORD"):
                del os.environ[name]
            settings = SecuritySettings()
            assert (settings.username, settings.password, settings.config_password) == ("admin", "admin", "a")

    def test_debug_mode_not_set_by_bare_env(self):
        """A bare DEBUG_MODE env var should NOT enable debug mode.
        Only HBOT_API_DEBUG_MODE should work (after the prefix fix).
        """
        with patch.dict(os.environ, {"DEBUG_MODE": "true"}, clear=False):
            from config import SecuritySettings
            settings = SecuritySettings()
            # After fix, DEBUG_MODE alone shouldn't enable debug mode
            # It should require HBOT_API_DEBUG_MODE
            assert settings.debug_mode is False, (
                "DEBUG_MODE env var enabled debug mode — "
                "env_prefix fix did not work"
            )

    def test_prefixed_debug_mode_works(self):
        """HBOT_API_DEBUG_MODE=true should enable debug mode."""
        with patch.dict(os.environ, {"HBOT_API_DEBUG_MODE": "true"}, clear=False):
            from config import SecuritySettings
            settings = SecuritySettings()
            assert settings.debug_mode is True

    def test_defaults_when_no_env(self):
        """Without any env vars, defaults should apply."""
        # Clear relevant env vars
        env_clear = {
            k: v for k, v in os.environ.items()
            if k not in ("USERNAME", "PASSWORD", "CONFIG_PASSWORD",
                        "HBOT_API_DEBUG_MODE", "DEBUG_MODE",
                        "HBOT_API_USERNAME", "HBOT_API_PASSWORD",
                        "HBOT_API_CONFIG_PASSWORD", "HBOT_API_DEPLOYMENT")
        }
        with patch.dict(os.environ, env_clear, clear=True):
            from config import SecuritySettings
            settings = SecuritySettings()
            assert settings.username == "admin"
            assert settings.password == "admin"
            assert settings.debug_mode is False
            assert settings.config_password == "a"
            assert settings.deployment == ""


class TestRefuseUnsafeDeployment:
    """HBOT_API_DEPLOYMENT=nas: no start with debug mode on or with a default password."""

    OWN = {
        "HBOT_API_USERNAME": "own-user",
        "HBOT_API_PASSWORD": "own-login-word",
        "HBOT_API_CONFIG_PASSWORD": "own-config-word",
    }

    @pytest.fixture
    def check(self, monkeypatch):
        """Read the settings from the environment, as the stack sets them, and check them."""
        from config import SecuritySettings, refuse_unsafe_deployment

        def _check(**environment):
            for name in (*self.OWN, "HBOT_API_DEBUG_MODE", "HBOT_API_DEPLOYMENT"):
                monkeypatch.delenv(name, raising=False)
            for name, value in environment.items():
                monkeypatch.setenv(name, value)
            refuse_unsafe_deployment(SecuritySettings())

        return _check

    @pytest.mark.parametrize("nas", ["nas", "NAS", " nas "])
    def test_debug_mode_is_refused(self, check, nas):
        with pytest.raises(RuntimeError) as refusal:
            check(**self.OWN, HBOT_API_DEPLOYMENT=nas, HBOT_API_DEBUG_MODE="true")
        assert "HBOT_API_DEBUG_MODE" in str(refusal.value)
        # No other setting is blamed, and no value is in the message.
        assert "PASSWORD" not in str(refusal.value)
        for value in self.OWN.values():
            assert value not in str(refusal.value)

    @pytest.mark.parametrize("name, default, other", [
        ("HBOT_API_PASSWORD", "admin", "HBOT_API_CONFIG_PASSWORD"),
        ("HBOT_API_CONFIG_PASSWORD", "a", "HBOT_API_PASSWORD"),
    ])
    @pytest.mark.parametrize("how", ["not set", "set to the default", "empty"])
    def test_a_default_or_empty_password_is_refused(self, check, name, default, other, how):
        environment = {**self.OWN, "HBOT_API_DEPLOYMENT": "nas"}
        if how == "not set":
            del environment[name]
        else:
            environment[name] = default if how == "set to the default" else ""
        with pytest.raises(RuntimeError) as refusal:
            check(**environment)
        message = str(refusal.value)
        assert name in message
        assert other not in message
        assert "admin" not in message
        assert "own-" not in message

    def test_everything_that_is_wrong_is_named_at_once(self, check):
        with pytest.raises(RuntimeError) as refusal:
            check(HBOT_API_DEPLOYMENT="nas", HBOT_API_DEBUG_MODE="true")
        for name in ("HBOT_API_DEBUG_MODE", "HBOT_API_PASSWORD", "HBOT_API_CONFIG_PASSWORD"):
            assert name in str(refusal.value)

    def test_a_default_user_name_does_not_stop_the_start(self, check):
        """The owner's stack runs like this today."""
        environment = {**self.OWN, "HBOT_API_DEPLOYMENT": "nas"}
        check(**environment)
        del environment["HBOT_API_USERNAME"]
        check(**environment)
        check(**environment, HBOT_API_USERNAME="admin")

    def test_without_the_setting_nothing_is_refused(self, check):
        check()
        check(HBOT_API_DEBUG_MODE="true")
        check(HBOT_API_DEPLOYMENT="", HBOT_API_DEBUG_MODE="true")

    @pytest.mark.parametrize("nested", ["", "elsewhere"])
    def test_a_nested_setting_does_not_switch_the_checks_off(self, check, monkeypatch, nested):
        """HBOT_SECURITY fills the application's settings too, and wins over the single names. Not over the NAS."""
        from config import Settings, refuse_unsafe_deployment
        check(**self.OWN, HBOT_API_DEPLOYMENT="nas")
        monkeypatch.setenv("HBOT_SECURITY", json.dumps({"deployment": nested, "debug_mode": True}))
        security = Settings(_env_file=None).security
        assert (security.deployment, security.debug_mode) == (nested, True)
        with pytest.raises(RuntimeError, match="HBOT_API_DEBUG_MODE"):
            refuse_unsafe_deployment(security)

    def test_a_nested_setting_can_name_the_nas(self, check, monkeypatch):
        from config import Settings, refuse_unsafe_deployment
        check(**self.OWN)
        monkeypatch.setenv("HBOT_SECURITY", json.dumps({"deployment": "nas", "debug_mode": True}))
        with pytest.raises(RuntimeError, match="HBOT_API_DEBUG_MODE"):
            refuse_unsafe_deployment(Settings(_env_file=None).security)

    def test_an_unknown_deployment_is_reported(self, check, caplog):
        """A misspelt value must not look like a checked start."""
        with caplog.at_level(logging.WARNING):
            check(HBOT_API_DEPLOYMENT="nsa")
        assert "HBOT_API_DEPLOYMENT" in caplog.text
        assert "nsa" not in caplog.text


class TestInsecureDefaultsWarning:
    """What is reported at every start, on the NAS and elsewhere."""

    @staticmethod
    def _report(caplog, **values):
        from config import SecuritySettings, warn_if_insecure_security_defaults
        own = {"username": "own-user", "password": "own-login-word", "config_password": "own-config-word"}
        with caplog.at_level(logging.WARNING):
            return warn_if_insecure_security_defaults(SecuritySettings(**{**own, **values}))

    def test_default_passwords_are_reported_by_the_name_that_changes_them(self, caplog):
        assert self._report(caplog, username="admin", password="admin", config_password="a") == [
            "HBOT_API_USERNAME", "HBOT_API_PASSWORD", "HBOT_API_CONFIG_PASSWORD"]
        assert [record.levelno for record in caplog.records] == [logging.CRITICAL]
        assert "in use for: HBOT_API_USERNAME, HBOT_API_PASSWORD, HBOT_API_CONFIG_PASSWORD." in caplog.text

    def test_a_default_user_name_alone_is_only_a_warning(self, caplog):
        assert self._report(caplog, username="admin") == ["HBOT_API_USERNAME"]
        assert [record.levelno for record in caplog.records] == [logging.WARNING]
        assert "HBOT_API_USERNAME" in caplog.text

    def test_settings_of_ones_own_are_not_reported(self, caplog):
        assert self._report(caplog) == []
        assert caplog.records == []
