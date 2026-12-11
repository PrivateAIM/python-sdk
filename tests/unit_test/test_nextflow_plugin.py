from unittest.mock import MagicMock

import pytest

from flamesdk.resources.node_config import NodeConfig
from flamesdk.plugins.nextflow.clients.nextflow_client import NextFlowClient


@pytest.fixture
def config(monkeypatch):
    monkeypatch.setenv("AUTHUP_TOKEN", "old-token")
    monkeypatch.setenv("DEPLOYMENT_NAME", "test")
    return NodeConfig()


@pytest.mark.parametrize("value, expected", [
    (None, False), ("", False), ("false", False), ("0", False),
    ("true", True), ("TRUE", True), ("1", True), ("yes", True), (" on ", True),
])
def test_add_plugin_env_parses_flag(config, monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("NF_PLUGIN", raising=False)
    else:
        monkeypatch.setenv("NF_PLUGIN", value)
    config.add_plugin_env("NF_PLUGIN")
    assert config.nf_plugin is expected


def test_add_plugin_env_keeps_existing_attribute(config, monkeypatch):
    config.nf_plugin = True
    monkeypatch.setenv("NF_PLUGIN", "false")
    config.add_plugin_env("NF_PLUGIN")
    assert config.nf_plugin is True


def test_refresh_token_updates_authorization_header(config):
    client = NextFlowClient(config, MagicMock())
    assert client.headers["Authorization"] == "Bearer old-token"
    client.refresh_token("new-token")
    assert client.headers["Authorization"] == "Bearer new-token"


def test_start_nf_run_without_s3_keys_sends_no_inputs(config):
    client = NextFlowClient(config, MagicMock())
    response = MagicMock()
    response.json.return_value = {"run_id": "run-1"}
    client.post = MagicMock(return_value=response)

    assert client.start_nf_run("store", "nf-core/demo", ["-r", "1.0.1"]) is True
    assert client.post.call_args.kwargs["json"]["inputs"] == []
    assert client.run_id == "run-1"
