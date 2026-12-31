# Changelog

All notable changes to this project will be documented in this file.

> **Note:** This CHANGELOG was created starting from version 0.12.0. Earlier changes are not documented here.

For any change that affects end users of this package, please add an entry under the **Unreleased** section. Briefly summarize the change and provide the link to the PR. Example:
- add GenAI attribute support for Amazon Bedrock models
  ([#300](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/300))

If your change does not need a CHANGELOG entry, add the "skip changelog" label to your PR.

## Unreleased
- fix(botocore): AWS SDK calls now propagate the active span in the `X-Amzn-Trace-Id` header when the request
  already has one, such as the trace header botocore adds in AWS Lambda. Root, Parent and Sampled come from the
  active span; all other fields, including `Lineage`, are kept unchanged.
  ([#1016](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1016))
- feat: the operator auto-instrumentation image's opt-in crash-loop guard
  (`OTEL_AWS_INSTRUMENTATION_GUARD_ENABLED=true`): in a Kubernetes container whose last two runs ended within 100
  seconds of the SDK starting, the SDK is skipped for the rest of the pod's life, and given back if the application
  fails without it too. Skip lines now say what decided: `SDK skipped by startup check:` or
  `SDK skipped by crash-loop guard:`, plus `SDK restored by crash-loop guard:`.
  ([#1017](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1017))
- fix: Application Signals now falls back to the stable OpenTelemetry semantic convention attributes when the legacy
  ones are absent: `server.address`/`server.port`, `network.peer.address`/`network.peer.port` and `url.full` for
  RemoteService, `url.full` and `http.request.method` for RemoteOperation, `http.response.status_code` for
  error/fault metrics and adaptive sampling, `db.system.name`/`db.operation.name`/`db.query.text`/`db.namespace` for
  database spans, and `messaging.operation.type` for messaging spans. Legacy attributes still take precedence.
  ([#1012](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1012))
- fix(crewai): record `gen_ai.tool.definitions` on chat spans from the tools CrewAI sends, not the serialized copy in
  `LLMCallStartedEvent.tools`.
  ([#996](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/996))
- fix(langchain): record each tool call once when it appears in both message content and the tool call list
  ([#968](https://github.com/aws-observability/aws-otel-python-instrumentation/issues/968))
- fix(crewai): record one `execute_tool` span per tool call when CrewAI retries a tool that raised, instead of one
  span per attempt. The span is an error only if the last attempt fails.
  ([#1004](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1004))
- fix: the operator auto-instrumentation image skips auto-instrumentation instead of breaking the application when it
  cannot start safely, for example on Python older than 3.10, using the OpenTelemetry Packaging bootstrap
  ([#986](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/986))
- fix: when auto-instrumentation in the operator image fails to initialize, it now undoes everything it started
  (instrumentation patches, SDK threads and providers, ServiceEvents, Dynamic Instrumentation, import hooks and its
  modules) so the application runs as if it was never injected; every skip is recorded with a reason code in
  `.results/<container>` and one `[aws-instrumentation]` stderr line, and removes the operator's variables
  ([#1002](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1002))
- fix: the operator auto-instrumentation image no longer replaces an application's own general libraries (urllib3,
  requests, certifi, ...) with its bundled versions, and the SDK no longer runs on the application's: the SDK imports
  private copies of them (`_adot_private`), and the originals come after the application's packages, for applications
  that import a library they never installed. The OpenTelemetry packages still come first. protobuf and psutil are
  shared with the application, whose version wins; an application with protobuf older than 4.21 (older than 5 on
  Python 3.14) is not instrumented, with reason `dependency_conflict`
  ([#1002](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/1002))

## v0.24.0 - 2026-11-20
- fix(langchain): report `stop` / `tool_call` / `length` instead of the raw Responses API status (`completed`)
  in `gen_ai.response.finish_reasons` with langchain-openai >= 1.8.5, using LangChain's `normalized_finish_reason`
  ([#983](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/983))
- feat: in Amazon Bedrock AgentCore Runtime (`AWS_EXECUTION_ENV=AWS_BedrockAgentCore_Runtime`), default
  `OTEL_PYTHON_ID_GENERATOR` to the new `snapshot_safe` ID generator. Like the upstream `random` generator, it
  generates fully random trace and span IDs, but reads them from `os.urandom`, so sessions restored from the same
  memory snapshot don't repeat IDs. An explicitly set `OTEL_PYTHON_ID_GENERATOR` still takes precedence.
  ([#985](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/985))
- fix: in Lambda, treat empty `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` values as
  unset, so traces fall back to the X-Ray UDP exporter again instead of being dropped. A non-empty
  `OTEL_EXPORTER_OTLP_ENDPOINT` still selects the OTLP exporter instead of X-Ray UDP, a behavior change
  since v0.23.0 ([#562](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/562))
  ([#987](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/987))

## v0.23.0 - 2026-11-18
- fix(crewai): record full tool definitions (name, description, and parameters) on CrewAI `chat`,
  `invoke_agent`, and `invoke_workflow` spans
  ([#972](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/972))
- fix: add the experimental opt-in `OTEL_AWS_EXPERIMENTAL_LOGS_SIZE_ESTIMATE_UNLIMITED_DEPTH=true` to include
  content nested beyond three levels when estimating CloudWatch Logs batch sizes. The default depth remains 3.
  This interim workaround reduces depth-related underestimation while legacy Gen AI log paths are migrated.
  ([#944](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/944))

- feat: support disabling Bedrock SDK instrumentation
  Setting `OTEL_PYTHON_DISABLED_INSTRUMENTATIONS=bedrock` skips SDK telemetry from Bedrock GenAI operations
  in botocore and aiobotocore, while keeping AgentCore and other AWS services instrumented.
  ([#976](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/976))
- fix(langchain): resolve response model and ID from generation metadata
  ([#974](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/974))
- feat: add CrewAI LiteAgent support. The CrewAI instrumentor now handles the `LiteAgentExecution*` events emitted
  by standalone `Agent.kickoff()` / `kickoff_async()`, so these runs produce an `invoke_agent` span and their LLM
  and tool spans stay in the caller's trace instead of each starting a new trace.
  ([#955](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/955))
- fix: prevent the GenAI nested CLIENT span processor from retaining state for remote or untracked parents,
  abandoned spans, or children that end after their parents.
  ([#971](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/971))
- fix: CrewAI error spans now set `error.type` to the exception class (for example `TimeoutError`), or `_OTHER`
  when it is unknown, instead of the full error message. The message could contain task descriptions, tool
  arguments or provider details, and made `error.type` unusable for grouping errors. The message is still
  recorded as the span status description.
  ([#962](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/962))
- fix(langchain): record `gen_ai.tool.definitions` (name, description, and parameters) on LangChain/LangGraph
  LLM spans for tools bound to the model, matching the upstream OpenTelemetry LangChain instrumentation
  ([#966](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/966))
- fix: in Lambda, treat `OTEL_EXPORTER_OTLP_ENDPOINT` as a custom trace endpoint, as the OTLP exporter
  spec requires. Setting only the generic endpoint previously fell back to the X-Ray UDP exporter, so
  traces never reached the configured collector
  ([#562](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/562))

## v0.22.0 - 2026-10-29
- fix: accept LangGraph interrupt and resume callbacks in the LangChain instrumentation, so they no longer log an
  `AttributeError` warning
  ([#959](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/959))
- fix(langchain): preserve the active agent context across LangGraph stream yields so child
  spans remain children of the graph's agent span while the consumer retains its original context.
  ([#957](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/957))
- fix(langchain): set `gen_ai.tool.call.id` on `execute_tool` spans from LangChain's `tool_call_id` (requires
  `langchain-core >= 1.1.2`, the first release that passes it to tool callbacks), add a
  `langgraph.checkpoint_ns` span attribute, and report Anthropic TTL cache writes
  (`ephemeral_5m_input_tokens`/`ephemeral_1h_input_tokens`) as `gen_ai.usage.cache_creation.input_tokens` instead
  of 0.
  ([#945](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/945))
- fix: suppress ASGI event spans independently of agent observability
  ([#950](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/950))
- fix: require `certifi >= 2026.10.18` so the Lambda layer no longer bundles the eMudhra (emSign) ECC Root CA - G3,
  distrusted after its intermediates were compromised
  ([GHSA-6q48-6c7w-9gw2](https://github.com/certifi/python-certifi/security/advisories/GHSA-6q48-6c7w-9gw2)).
  ([#949](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/949))
- fix: on Lambda, UDP span exports larger than the 65,507 byte datagram limit are split across datagrams instead of
  being dropped with `Message too long`; a single oversized span has its longest string attributes truncated and is
  marked with `aws.otel.udp.truncated`.
  ([#939](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/939))
- fix: `AwsAuthSession` no longer caches a `None` credential result, so a single failed credential lookup (for
  example an IMDS timeout, which botocore reports as `None` rather than raising) no longer leaves every later OTLP
  export unsigned for the life of the process.
  ([#941](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/941))
- fix: honor `OTEL_EXPORTER_OTLP_LOGS_COMPRESSION` and `OTEL_EXPORTER_OTLP_COMPRESSION` in the AWS OTLP logs
  exporter, retaining gzip as the default when neither variable is configured.
  ([#934](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/934))
- fix: with `OTEL_AWS_HTTP_OPERATION_PATHS` set, child spans now inherit the overridden operation from their server
  span, so dependency metrics are reported under the same operation as the service metrics instead of the original
  span name.
  ([#931](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/931))
- feat: register ``otlp/sigv4`` exporter entry points for logs, metrics, and traces,
  with optional shared and signal-specific signing service overrides,
  environment-configured signing regions, and botocore sessions.
- revert: remove the `aws_sigv4` OTLP credential-provider entry point and session factory introduced in #794.
  ([#926](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/926))
- chore: update OpenTelemetry dependencies to 1.45.1/0.66b1. The CloudWatch Logs OTLP exporter now relies on the
  upstream OTLP HTTP client's retry handling, which retries HTTP 429, 502, 503 and 504 and honors `Retry-After`
  (previously 408, 429 and all 5xx were retried). `requests` is now declared as a direct dependency.
  ([#905](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/905))
- fix(mcp): inject client transport info into `ClientSession` to preserve it across task and thread boundaries
  ([#921](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/921))
- feat: recognize and SigV4-sign X-Ray, CloudWatch Logs, and CloudWatch Metrics OTLP endpoints in every AWS
  partition: GovCloud, European Sovereign Cloud (`amazonaws.eu`), ISO (`c2s.ic.gov`), ISO-B (`sc2s.sgov.gov`),
  ISO-E (`cloud.adc-e.uk`), and ISO-F (`csp.hci.ic.gov`), in addition to commercial and China. Agent observability
  default endpoints now use the partition's DNS suffix.

## v0.21.0 - 2026-10-01

- fix(agent-observability): support X-Ray and CloudWatch Logs OTLP endpoints in AWS China regions
- feat(metrics): sign collector-less OTLP metrics with SigV4 when exporting to the CloudWatch Metrics
  OTLP endpoint, in both the commercial and AWS China partitions. Requires
  `OTEL_METRICS_EXPORTER=otlp`, `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL=http/protobuf`, and
  `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=https://monitoring.<region>.amazonaws.com/v1/metrics`
  (`.amazonaws.com.cn` in China). An `Authorization` header set in
  `OTEL_EXPORTER_OTLP_<SIGNAL>_HEADERS` is preserved and SigV4 is not applied on top.

## v0.20.0 - 2026-09-14

- feat(genai): add AWS-prefixed controls for GenAI instrumentation, MCP HTTP suppression, OpenAI Agents
  trace export, and span attribute redaction; retain `AWS_AGENTIC_INSTRUMENTATION` and
  `OTEL_MCP_SUPPRESS_HTTP_INSTRUMENTATION` as legacy fallbacks
  ([#893](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/893))
- fix: restrict native GenAI instrumentations to supported dependency major versions
  ([#884](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/884))
- fix(langchain): propagate first input, last output, and system instructions to internal agent spans
  ([#889](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/889))
- feat: redact span, span event, and span link attributes via `AWS_REDACT_SPAN_ATTRIBUTES`
  ([#886](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/886))
- feat(langchain): classify LangGraph StateGraph invocations as agent or workflow spans through the Pregel runtime
  ([#888](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/888))
- fix: stop logging a noisy `Invalid key/value pair (xrsr, None) found.` warning on span creation when no
  X-Ray sampling rule hash is available
  ([#874](https://github.com/aws-observability/aws-otel-python-instrumentation/issues/874))
- fix(crewai): correctly complete and isolate spans across tool calls and concurrent crew runs
  ([#881](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/881))
- fix(mcp-instrumentation): record errors and session IDs on MCP session spans
  ([#880](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/880))
- [BREAKING CHANGE] Delete experimental code level attributes
  ([#883](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/883))
- Only demote duplicate nested GenAI client spans
  ([#872](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/872))
- (fix): Align and capture missing GenAI request attributes from framework LLM calls
  ([#871](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/871))
- fix: align LlamaIndex tools with the OTel GenAI schema and expand GenAI contract coverage
  ([#866](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/866))
- feat(openai-agents): [BREAKING CHANGE] add native ADOT OpenAI Agents instrumentation and remove the
  `opentelemetry-instrumentation-openai-agents-v2` dependency
  ([#865](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/865))
- fix: support non-recording parent spans in `AttributePropagatingSpanProcessor`
  ([#744](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/744))
- feat: attribute presigned S3 URLs as `AWS::S3` dependencies in Application Signals, opt-in via
  `OTEL_AWS_APPLICATION_SIGNALS_PRESIGNED_URL_ATTRIBUTION_ENABLED`
  ([#841](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/841))
- fix: redact AWS presigned URL credentials from span attributes
  ([#840](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/840))
- fix(genai): capture per-call token usage for Amazon Bedrock (and Anthropic) in crewai and langchain by reading provider-specific usage keys — crewai's Converse `inputTokens`/`outputTokens` and langchain's `ChatBedrockConverse` message `usage_metadata`
  ([#838](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/838))

## v0.19.0 - 2026-07-22

- fix(mcp): fall back to HTTP headers for server-side trace context when `params._meta` is absent
  ([#829](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/829))
- fix(mcp-instrumentation): always inject W3C trace context into outbound HTTP request headers so MCP servers that read context only from HTTP (API Gateways, service meshes, non-Python MCP servers) can join the caller's trace, even with `OTEL_MCP_SUPPRESS_HTTP_INSTRUMENTATION` enabled
  ([#827](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/827))
- Nightly dependency update: OpenTelemetry 1.44.0/0.65b0
  ([#799](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/799))
- feat(genai): capture user input and agent output on llama_index invoke_agent spans
  ([#824](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/824))
- fix(crewai): use native per-call token usage when crewai provides it
  ([#822](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/822))
- fix(crewai): normalize tool description across crewai versions
  ([#821](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/821))
- fix(serviceevents): key the incident-snapshot dedup hash on operation + bounded throw-site origin (`module/path.function`)
  ([#825](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/825))
- fix(crewai): report per-call LLM token usage instead of cumulative total
  ([#806](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/806))
- fix(genai): serialize tool call arguments/results and blob bytes to match OTel util-genai (primitives kept native, bytes base64-encoded)
  ([#817](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/817))
- feat(genai): capture user input and agent output on invoke_agent spans
  ([#815](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/815))
- refactor(serviceevents): make the endpoint span processor framework-agnostic
- fix(serviceevents): gate incident trace correlation on the SAMPLED flag and harden incident dedup/rate-limiting
- fix(genai): serialize list-valued message content into typed parts so multimodal/reasoning content is no longer stringified to a Python repr in `gen_ai.input/output.messages` across langchain, llama_index, and crewai
  ([#805](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/805))
- feat: add OTel lite SDK for Lambda cold start optimization
  ([#789](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/789))

## v0.18.0 - 2026-06-18

- Nightly dependency update: OpenTelemetry 1.42.1/0.63b1
  ([#762](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/762))
- feat(agent-observability): add `AWS_AGENTIC_INSTRUMENTATION` (`auto`/`enabled`/`disabled`, case-insensitive) as an escape hatch over auto-detection when `AGENT_OBSERVABILITY_ENABLED=true`; the switch only governs AWS native instrumentors and never disables third-party ones
  ([#769](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/769))
- fix(otlp-aws-exporter): avoid `RecursionError` when `pip_system_certs` replaces `ssl.SSLContext` (truststore injection) by rebinding stale `botocore`/`urllib3` SSL context references and caching credentials in `AwsAuthSession`
- feat: add opt-in Dynamic Instrumentation (runtime breakpoints/probes) gated by `OTEL_AWS_DYNAMIC_INSTRUMENTATION_ENABLED` (default off)
  ([#761](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/761))
- feat(serviceevents): add function metrics, endpoint tracking, error counts, deployment events, and incident snapshots emitted via OTLP
  ([#763](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/763))
- feat: support environment-configured endpoint visibility for HTTP operation names
  ([#718](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/718))
- fix(lambda-layer): Standardize CompactConsoleLogRecordExporter output with CloudWatch OTLP backend schema.
  ([#715](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/715))
- fix(agent-observability): fall back to OTEL_EXPORTER_OTLP_ENDPOINT for unsampled spans; also export unsampled spans to non-AWS endpoints
  ([#738](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/738))
- feat: auto-detect and mutually exclude AWS native vs third-party agentic instrumentors; add `AWS_AGENTIC_INSTRUMENTATION_OPT_IN` env var to override auto-detection
  ([#729](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/729))
- fix(lambda-layer): align context propagation with JS — delegate to global propagator so W3C traceparent is no longer ignored when X-Ray active tracing is enabled
  ([#727](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/727))

## v0.17.1 - 2026-05-22

- feat(agent-observability): add `AWS_GENAI_CONTENT_EXTRACTION_OPT_OUT` env var to allow disabling LLO content extraction from spans
  ([#741](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/741))
- fix(mcp-instrumentation): suppress MCP `/ping` spans when agent observability is enabled
  ([#748](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/748))
- fix: pin urllib3 to 2.7.0 to fix CVE-2026-44431 and CVE-2026-44432
  ([#753](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/753))

## v0.17.0 - 2026-04-08

- fix(lambda-layer): Disable all agentic instrumentation in Lambda by default
  ([#710](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/710))
- fix(genai-instrumentors): cleanup code, align with OTel GenAI semconv, add missing attributes and fix deprecated usage
  ([#706](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/706))
- feat(genai-instrumentation): add oldest/latest dependency testing and scheduled instrumentation tests for GenAI libraries
  ([#708](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/708))
- feat(instrumentors): add invoke_workflow span support for LlamaIndex AgentWorkflow and CrewAI
  ([#705](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/705))
- feat: add OpenTelemetry package version compatibility check at distro startup
  ([#694](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/694))
- feat(llama_index-instrumentation): add llama-index to agent observability disabled instrumentations
  ([#704](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/704))
- fix(langchain-instrumentor): expand provider detection for all supported LLM providers
  ([#702](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/702))
- feat: add LLO handler support for gen_ai.input.messages, gen_ai.output.messages, and gen_ai.system_instructions
  ([#699](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/699))
- feat: add GenAiNestedClientSpanProcessor to deduplicate nested client spans
  ([#698](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/698))
- feat: suppress redundant HTTP/ASGI and initialization spans in MCP instrumentation
  ([#695](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/695))
- feat: [BREAKING CHANGE] introduce AWS_AGENTIC_OBSERVABILITY_OPT_IN and refactor agent observability config
  ([#691](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/691))
- feat: propagate HTTP context for MCP requests and prefix all span names with mcp
  ([#683](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/683))
- feat: add threading instrumentation dependency
  ([#685](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/685))
- feat: add openai-agents-v2 instrumentation dependency
  ([#684](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/684))
- feat: add BaggageSpanProcessor by default in ADOT
  ([#687](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/687))
- feat: Rewrite CrewAI instrumentation using Event based approach
  ([#681](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/681))

## v0.16.0 - 2026-03-13

- Tests and Doc Updates for Adding Python 3.14 Support
  ([#670](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/670))
- feat: [BREAKING CHANGE] Disable upstream crewai/langchain instrumentations and respect OTLP base endpoint for Agent observability
  ([#668](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/668))
- feat: Add native MCP instrumentation support
  ([#655](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/655))
- Add native LangChain instrumentation support
  ([#589](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/589))
- feat: Allow disabling of default anomaly condition
  ([#660](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/660))
- Add baggage env variable span processor and agent observability version config
  ([#658](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/658))
- Fix AwsCloudWatchOtlpBatchLogRecordProcessor custom _export not being invoked; rename otlp_aws_logs_exporter to otlp_aws_log_record_exporter
  ([#611](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/611))
- Add native LlamaIndex instrumentation support
  ([#595](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/595))
- Add native CrewAI instrumentation support
  ([#586](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/586))

## v0.15.0 - 2026-02-06

- fix: Pin protobuf version to prevent Any recursion depth bypass (CVE-2026-0994)
  ([#602](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/602))
- fix: Ensure AlwaysRecordSampler respects root sampling result attributes
  ([#594](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/594))
- Adaptive Sampling support
  ([#576](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/576))
- Fix: Support new fields in X-Ray API responses
  ([#577](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/577))
- Sign Lambda layer by AWS Signer
  ([#573](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/573))
- Support PyPI Signature
  ([#571](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/571))
- Remove redundant environment variable configuration in Lambda layer
  ([#570](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/570))
- Add custom ADOT UserAgent for OTLP Spans Exporter
  ([#554](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/554))
- Disable django instrumentation if DJANGO_SETTINGS_MODULE is not set
  ([#549](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/549))
- [PATCH] Add safety check for bedrock ConverseStream responses
  ([#547](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/547))
- Add Service and Environment dimensions to EMF metrics when Application Signals EMF export is enabled
  ([#548](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/548))
- Refactor configuration for adding Application Signals Dimensions to EMF exporter
  ([#552](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/552))
- Fix CVE-2025-66471 and CVE-2026-21441. No associated PR since `urllib3` dependency will auto-bump to the latest `2.6.x` version upon release.
- Update opentelemetry-sdk-extension-aws to version 2.1.0, and remove unneeded Resource Detector patches
  ([#572](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/572))
- Add cloud.platform attribute to resource attributes in lambda
  ([#561](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/561))
- Bump OTel dependencies to 1.39.1/0.60b1
  ([#596](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/596))

## v0.14.2 - 2026-01-15
- Fix: Support new fields in X-Ray API responses
  ([#577](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/577))
- Fix CVE-2025-66471 and CVE-2026-21441. No associated PR since `urllib3` dependency will auto-bump to the latest `2.6.x` version upon release.
- Add cloud.platform attribute to resource attributes in lambda
  ([#561](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/561))
- Sign Lambda layer by AWS Signer
  ([#573](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/573))
- Update opentelemetry-sdk-extension-aws to version 2.1.0, and remove unneeded Resource Detector patches
  ([#572](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/572))
- Support PyPI Signature
  ([#571](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/571))
- Remove redundant environment variable configuration in Lambda layer
  ([#570](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/570))

## v0.14.1 - 2025-12-15
- Add custom ADOT UserAgent for OTLP Spans Exporter
  ([#554](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/554))
- Disable django instrumentation if DJANGO_SETTINGS_MODULE is not set
  ([#549](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/549))
- Add Service and Environment dimensions to EMF metrics when Application Signals EMF export is enabled
  ([#548](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/548))
- Refactor configuration for adding Application Signals Dimensions to EMF exporter
  ([#552](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/552))
- Fix CVE-2025-66471. No associated PR since `urllib3` dependency will auto-bump to `2.6.x` upon release.
- [PATCH] Add safety check for bedrock ConverseStream responses
  ([#547](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/547))


## v0.14.0 - 2025-11-19
- Add Resource and CFN Attributes for Bedrock AgentCore spans
  ([#495](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/495))
- Add botocore instrumentation extension for Bedrock AgentCore services with span attributes
  ([#490](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/490))
- [PATCH] Only decode JSON input buffer in Anthropic Claude streaming
    ([#497](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/497))
- Fix timeout handling for exceeded deadline in retry logic in OTLPAwsLogsExporter
  ([#501](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/501))
- Fix: Unable to run ADOT Python unit tests with latest Tox release
  ([#521](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/521))
- Fix Gevent patch regression with correct import order
  ([#522](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/522))
- Support credentials provider name for BedrockAgentCore Identity
  ([#534](https://github.com/aws-observability/aws-otel-python-instrumentation/pull/534))
