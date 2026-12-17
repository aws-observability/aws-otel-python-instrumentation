# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The server side is off by default (``CW_PLUGIN_RESPONSE_PEER_SEND``); these tests exercise it, so they turn it on.
Tests of the switches themselves override this. No declarative configuration file unless a test sets one."""
import pytest
from plugins.opentelemetry.cloudwatch import _declarative_config


@pytest.fixture(autouse=True)
def _send_on(monkeypatch):
    monkeypatch.setenv("CW_PLUGIN_RESPONSE_PEER_SEND", "true")
    monkeypatch.delenv("CW_PLUGIN_RESPONSE_PEER_READ", raising=False)
    monkeypatch.delenv(_declarative_config.OTEL_CONFIG_FILE, raising=False)
    _declarative_config.reset_cache()
    yield
    _declarative_config.reset_cache()
