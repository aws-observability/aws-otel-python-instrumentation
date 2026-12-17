# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The server side is off by default (``CW_PLUGIN_RESPONSE_PEER_SEND``); these tests exercise it, so they turn it on.
Tests of the switches themselves override this."""
import pytest


@pytest.fixture(autouse=True)
def _send_on(monkeypatch):
    monkeypatch.setenv("CW_PLUGIN_RESPONSE_PEER_SEND", "true")
    monkeypatch.delenv("CW_PLUGIN_RESPONSE_PEER_READ", raising=False)
