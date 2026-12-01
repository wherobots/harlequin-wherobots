import os
import unittest
from unittest.mock import patch

import click
from click.testing import CliRunner

from harlequin_wherobots import WHEROBOTS_ADAPTER_OPTIONS
from harlequin_wherobots.adapter import HarlequinWherobotsAdapter


def build_command(adapters: list[HarlequinWherobotsAdapter]) -> click.Command:
    """A stand-in for Harlequin's CLI: it attaches the adapter's options and builds the
    adapter inside the command callback, where Harlequin does."""

    @click.command()
    @click.argument("conn_str", nargs=-1)
    def cmd(conn_str, **kwargs):
        adapters.append(HarlequinWherobotsAdapter(conn_str=conn_str, **kwargs))

    for option in WHEROBOTS_ADAPTER_OPTIONS:
        option.to_click()(cmd)
    return cmd


class TestEnvironmentCredentials(unittest.TestCase):
    @patch.dict(os.environ, {"WHEROBOTS_API_KEY": "env-key"}, clear=True)
    def test_api_key_read_from_environment(self):
        adapter = HarlequinWherobotsAdapter(conn_str=())
        self.assertEqual(adapter.api_key, "env-key")
        self.assertIsNone(adapter.token)

    @patch.dict(os.environ, {"WHEROBOTS_TOKEN": "env-token"}, clear=True)
    def test_token_read_from_environment(self):
        adapter = HarlequinWherobotsAdapter(conn_str=())
        self.assertEqual(adapter.token, "env-token")
        self.assertIsNone(adapter.api_key)

    @patch.dict(os.environ, {"WHEROBOTS_API_KEY": "env-key"}, clear=True)
    def test_explicit_api_key_wins_over_environment(self):
        adapter = HarlequinWherobotsAdapter(conn_str=(), api_key="given-key")
        self.assertEqual(adapter.api_key, "given-key")

    @patch.dict(os.environ, {"WHEROBOTS_TOKEN": "env-token"}, clear=True)
    def test_explicit_api_key_not_overridden_by_environment_token(self):
        adapter = HarlequinWherobotsAdapter(conn_str=(), api_key="given-key")
        self.assertEqual(adapter.api_key, "given-key")
        self.assertIsNone(adapter.token)

    @patch.dict(os.environ, {"WHEROBOTS_API_KEY": ""}, clear=True)
    def test_empty_environment_variable_is_ignored(self):
        adapter = HarlequinWherobotsAdapter(conn_str=())
        self.assertIsNone(adapter.api_key)


class TestCommandLineCredentialsWarning(unittest.TestCase):
    def invoke(self, args: list[str], env: dict[str, str] | None = None):
        adapters: list[HarlequinWherobotsAdapter] = []
        with patch.dict(os.environ, env or {}, clear=True):
            result = CliRunner().invoke(build_command(adapters), args)
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(len(adapters), 1)
        return adapters[0], result.stderr

    def test_warns_for_api_key_flag(self):
        adapter, stderr = self.invoke(["--api-key", "secret-key"])
        self.assertEqual(adapter.api_key, "secret-key")
        self.assertIn("--api-key", adapter.credentials_warning)
        self.assertIn("WHEROBOTS_API_KEY", adapter.credentials_warning)
        self.assertIn("--api-key", stderr)
        self.assertNotIn("secret-key", stderr)

    def test_warns_for_short_api_key_flag(self):
        adapter, _ = self.invoke(["-k", "secret-key"])
        self.assertIn("--api-key", adapter.credentials_warning)

    def test_warns_for_token_flag(self):
        adapter, _ = self.invoke(["--token", "secret-token"])
        self.assertIn("--token", adapter.credentials_warning)
        self.assertIn("WHEROBOTS_TOKEN", adapter.credentials_warning)

    def test_warns_for_both_flags(self):
        adapter, _ = self.invoke(["--api-key", "secret-key", "--token", "secret-token"])
        self.assertIn("--api-key", adapter.credentials_warning)
        self.assertIn("--token", adapter.credentials_warning)

    @patch.dict(os.environ, {}, clear=True)
    def test_no_warning_for_values_not_typed_on_the_command_line(self):
        adapters: list[HarlequinWherobotsAdapter] = []
        result = CliRunner().invoke(
            build_command(adapters), [], default_map={"api_key": "profile-key"}
        )
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(adapters[0].api_key, "profile-key")
        self.assertEqual(adapters[0].credentials_warning, "")

    def test_no_warning_for_environment_credentials(self):
        adapter, stderr = self.invoke([], env={"WHEROBOTS_API_KEY": "env-key"})
        self.assertEqual(adapter.api_key, "env-key")
        self.assertEqual(adapter.credentials_warning, "")
        self.assertEqual(stderr, "")

    @patch.dict(os.environ, {}, clear=True)
    def test_no_warning_outside_a_command(self):
        adapter = HarlequinWherobotsAdapter(conn_str=(), api_key="profile-key")
        self.assertEqual(adapter.credentials_warning, "")


class TestConnectPassesWarning(unittest.TestCase):
    @patch.dict(os.environ, {}, clear=True)
    @patch("harlequin_wherobots.adapter.HarlequinWherobotsConnection")
    def test_warning_becomes_init_message(self, connection):
        adapter = HarlequinWherobotsAdapter(conn_str=(), api_key="key")
        adapter.credentials_warning = "be careful"
        adapter.connect()
        self.assertEqual(connection.call_args.kwargs["init_message"], "be careful")


if __name__ == "__main__":
    unittest.main()
