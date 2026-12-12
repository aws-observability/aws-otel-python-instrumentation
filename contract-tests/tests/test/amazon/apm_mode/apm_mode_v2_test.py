# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import time

from typing_extensions import override

from amazon.apm_mode.apm_mode_contract_test_base import (
    APP_SIGNALS_SCOPE,
    SPAN_MARKER,
    SPAN_METRICS_CALLS,
    SPAN_METRICS_SCOPE,
    ApmModeContractTestBase,
)
from amazon.utils.application_signals_constants import AWS_LOCAL_SERVICE, ERROR_METRIC, FAULT_METRIC, LATENCY_METRIC


class ApmModeV2Test(ApmModeContractTestBase):
    __test__ = True

    @override
    def apm_mode(self) -> str:
        return "v2"

    def test_emits_only_span_metrics(self) -> None:
        self.call_success()
        # Give an Application Signals export (every 50 ms here) the time to arrive, if there were one.
        time.sleep(1)

        metrics = self.mock_collector_client.get_metrics({SPAN_METRICS_CALLS}, exact_match=False)

        self.assertEqual(self.scopes_of(metrics, SPAN_METRICS_CALLS), {SPAN_METRICS_SCOPE})
        self.assertNotIn(APP_SIGNALS_SCOPE, {metric.scope_metrics.scope.name for metric in metrics})
        application_signals_metrics = {LATENCY_METRIC, ERROR_METRIC, FAULT_METRIC}
        self.assertFalse([metric for metric in metrics if metric.metric.name.lower() in application_signals_metrics])

        span = self.server_span(self.mock_collector_client.get_traces())
        self.assertTrue({SPAN_MARKER, AWS_LOCAL_SERVICE}.issubset(self.attribute_keys(span)))
