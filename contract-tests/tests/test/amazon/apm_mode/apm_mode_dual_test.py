# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
from typing_extensions import override

from amazon.apm_mode.apm_mode_contract_test_base import (
    APP_SIGNALS_SCOPE,
    SPAN_MARKER,
    SPAN_METRICS_CALLS,
    SPAN_METRICS_DURATION,
    SPAN_METRICS_SCOPE,
    ApmModeContractTestBase,
)
from amazon.utils.application_signals_constants import AWS_LOCAL_SERVICE, LATENCY_METRIC


class ApmModeDualTest(ApmModeContractTestBase):
    __test__ = True

    @override
    def apm_mode(self) -> str:
        return "dual"

    def test_emits_application_signals_and_span_metrics(self) -> None:
        self.call_success()

        metrics = self.mock_collector_client.get_metrics({LATENCY_METRIC, SPAN_METRICS_CALLS}, exact_match=False)

        self.assertEqual(self.scopes_of(metrics, LATENCY_METRIC), {APP_SIGNALS_SCOPE})
        self.assertEqual(self.scopes_of(metrics, SPAN_METRICS_CALLS), {SPAN_METRICS_SCOPE})
        self.assertEqual(self.scopes_of(metrics, SPAN_METRICS_DURATION), {SPAN_METRICS_SCOPE})

        span = self.server_span(self.mock_collector_client.get_traces())
        self.assertTrue({SPAN_MARKER, AWS_LOCAL_SERVICE}.issubset(self.attribute_keys(span)))
