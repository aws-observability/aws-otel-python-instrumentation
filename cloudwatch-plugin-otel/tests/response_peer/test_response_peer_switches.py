# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""CW_PLUGIN_RESPONSE_PEER_SEND (default false) and CW_PLUGIN_RESPONSE_PEER_READ (default true)."""
import logging

import pytest
from plugins.opentelemetry.cloudwatch import response_peer

SEND = response_peer.CW_PLUGIN_RESPONSE_PEER_SEND
READ = response_peer.CW_PLUGIN_RESPONSE_PEER_READ


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(SEND, raising=False)
    monkeypatch.delenv(READ, raising=False)
    monkeypatch.delenv("OTEL_SDK_DISABLED", raising=False)
    response_peer.uninstall()
    yield
    response_peer.uninstall()


def test_defaults_send_off_read_on():
    assert response_peer.send_enabled() is False
    assert response_peer.read_enabled() is True
    assert response_peer.enabled() is True


@pytest.mark.parametrize("value, expected", [("true", True), ("TRUE", True), (" false ", False), ("False", False)])
def test_switch_values(monkeypatch, value, expected):
    monkeypatch.setenv(SEND, value)
    monkeypatch.setenv(READ, value)
    assert response_peer.send_enabled() is expected
    assert response_peer.read_enabled() is expected


def test_invalid_value_uses_default_and_warns(monkeypatch, caplog):
    monkeypatch.setenv(SEND, "yes")
    monkeypatch.setenv(READ, "0")
    with caplog.at_level(logging.WARNING):
        assert response_peer.send_enabled() is False
        assert response_peer.read_enabled() is True
    assert SEND in caplog.text and READ in caplog.text


def test_default_installs_clients_only():
    summary = response_peer.install()
    assert summary.startswith("server=off; clients=")
    assert "clients=off" not in summary


def test_send_on_read_off_installs_server_only(monkeypatch):
    monkeypatch.setenv(SEND, "true")
    monkeypatch.setenv(READ, "false")
    summary = response_peer.install()
    assert summary.endswith("clients=off")
    assert summary.startswith("server=propagator")


def test_both_off_is_disabled(monkeypatch):
    monkeypatch.setenv(SEND, "false")
    monkeypatch.setenv(READ, "false")
    assert response_peer.enabled() is False
    assert response_peer.response_peer_step() is None
