# cloudwatch-plugin-otel

Amazon CloudWatch plugin for OpenTelemetry.

## Span metrics

The span metrics instrumentor registers a span processor that emits:

- `traces.span.metrics.calls`, a counter (unit `{call}`) incremented once per ended span.
- `traces.span.metrics.duration`, a histogram of span duration in seconds.

Both metrics use the `cloudwatch.plugin.otel.span_metrics` instrumentation
scope. They include `span.name`, `span.kind`, `status.code`, and supported
HTTP, RPC, database, messaging, and error semantic-convention attributes when
those attributes are present on the span. `service.name` is carried by the
metric's resource (the host SDK's resource), not duplicated on each datapoint.

The instrumentor also wraps the active root sampler. A `DROP` decision becomes
`RECORD_ONLY`, allowing the span processor to derive metrics without changing
which spans are exported.

### Usage

Installing this package registers `SpanMetricsInstrumentor` as an
`opentelemetry_instrumentor` entry point. It is loaded automatically when the
application runs with OpenTelemetry auto-instrumentation:

```shell
opentelemetry-instrument python app.py
```

It can also be enabled programmatically:

```python
from plugins.opentelemetry.cloudwatch import SpanMetricsInstrumentor

SpanMetricsInstrumentor().instrument()
```

Pass `tracer_provider` or `meter_provider` to `instrument()` when using
application-managed providers:

```python
SpanMetricsInstrumentor().instrument(
    tracer_provider=tracer_provider,
    meter_provider=meter_provider,
)
```

The connector binds its meter when it is created. Configure the global
`MeterProvider`, or pass `meter_provider`, before instrumenting so the derived
metrics are recorded.

### With the AWS Distro for OpenTelemetry

The AWS Distro for OpenTelemetry (ADOT) Python bundles this span metrics
processor. With Application Signals enabled, set `CLOUDWATCH_APM_MODE=dual` or
`v2` instead of installing this package; see
[Application Signals with OpenTelemetry span metrics](https://github.com/aws-observability/aws-otel-python-instrumentation/blob/main/docs/application-signals-span-metrics.md).

When this package (a release after 0.1.1) is installed next to ADOT anyway:

- ADOT's record-everything sampler is not wrapped again.
- With `dual` or `v2`, ADOT registers the processor itself and skips this
  package's `span_metrics` instrumentor. A programmatic `instrument()` call finds
  ADOT's processor and does nothing, so span metrics are produced once. With
  0.1.1 or earlier, do not call `instrument()` in `dual` or `v2`.
- Without a mode (`v1`), this package works as described above. Set
  `OTEL_METRICS_EXPORTER=otlp`: the Application Signals setup sets it to `none`,
  and spans are only marked with `aws.otel.span.metrics.schema` when `otlp` is
  configured.

## GenAI observability

The plugin bridges OpenTelemetry GenAI instrumentations to the CloudWatch GenAI observability console and
AgentCore Evaluations. GenAI features apply under auto-instrumentation (`opentelemetry-instrument`).

Supported:

- LangChain / LangGraph, with the upstream `opentelemetry-instrumentation-genai-langchain`, which you install. It
  works with only `langchain-core` installed.
- LlamaIndex, with the upstream `opentelemetry-instrumentation-genai-llama-index` and a provider instrumentation
  for your model client (Bedrock: `opentelemetry-instrumentation-genai-bedrock`), which you install. The plugin
  warns if either is missing. With Bedrock Converse streaming, model-call spans lose the request context (a
  LlamaIndex issue), so use `streaming=False` for evaluable sessions.
- OpenAI Agents SDK, with the upstream `opentelemetry-instrumentation-genai-openai-agents` and, for models called
  through the OpenAI client, `opentelemetry-instrumentation-genai-openai`, which you install. The plugin warns if
  the latter is missing. For `LitellmModel` calls, and `AnyLLMModel` calls that use the chat-completions API (not
  the Responses API, which `AnyLLMModel` uses when the provider supports it), the plugin records the model calls
  itself, as `chat` spans under the instrumentation scope `cloudwatch.plugin.otel.genai.openai_agents`. AgentCore
  Evaluations does not read spans under that scope, so it cannot evaluate these model calls. If
  `opentelemetry-instrumentation-litellm` is instrumenting, the plugin leaves `LitellmModel` calls to it.
- Strands Agents, with no extra install: Strands emits its own spans, and the plugin adds the session and agent
  identity. Any process with `strands-agents` installed is treated as a Strands agent; set
  `CW_PLUGIN_GENAI_ENABLED=false` if it isn't one.

### Content capture

For util-genai-based instrumentations (LangChain, LlamaIndex, OpenAI Agents, their provider instrumentations, and
the plugin's own OpenAI Agents model-call spans), `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT` controls
whether prompts, responses and tool arguments/results are recorded:

| Value | Content is recorded |
|---|---|
| unset or `NO_CONTENT` | nowhere |
| `true` or `SPAN_ONLY` | on span attributes |
| `EVENT_ONLY` | in log events |
| `SPAN_AND_EVENT` | on span attributes and in log events |

For AgentCore Evaluations, set `true` or `SPAN_ONLY`. With the OpenAI Agents SDK, content is recorded only while the
SDK's `trace_include_sensitive_data` is on (the default; `OPENAI_AGENTS_TRACE_INCLUDE_SENSITIVE_DATA=false` turns it
off).

Strands records prompts, responses and tool input/output by default, regardless of this variable. Its own setting
controls that: for example, `OTEL_SEMCONV_STABILITY_OPT_IN=gen_ai_unredacted_attributes=` redacts all of them.

### Sessions and agent identity

Spans get `session.id` from W3C baggage `session.id` (this needs the `baggage` propagator, on by default). Like any
baggage, it is also sent to downstream calls. In a server, the session id must arrive with the request: the caller
sends a `baggage: session.id=<id>` header (AgentCore Runtime does this for you), or your middleware sets the baggage
before OpenTelemetry's server middleware runs. Set inside a handler, it misses the SERVER span, and AgentCore
Evaluations then splits the session. Code that starts its own root spans (scripts, workers) can attach it:

```python
from opentelemetry import baggage, context
token = context.attach(baggage.set_baggage("session.id", session_id))
...  # start the spans of this session
context.detach(token)
```

Spans and logs get the resource attribute `aws.service.type=gen_ai_agent` (and, on AgentCore Runtime,
`cloud.resource_id` and `cloud.platform`) unless you set them yourself, for example in `OTEL_RESOURCE_ATTRIBUTES`.
`cloud.resource_id` assumes the `DEFAULT` runtime endpoint; for another endpoint, set
`OTEL_RESOURCE_ATTRIBUTES=cloud.resource_id=arn:aws:bedrock-agentcore:<region>:<account>:runtime/<runtime-id>/runtime-endpoint/<endpoint>:<endpoint>`.

### Settings

`CW_PLUGIN_GENAI_ENABLED=false` turns off the plugin's GenAI features. Plugin log lines start with `CW-PLUGIN`.

## License

This project is licensed under the Apache-2.0 License. See [LICENSE](./LICENSE).
