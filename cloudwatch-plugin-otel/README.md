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

## Response peer

Each service tells its callers its own name, so client metrics name the service called (a service graph from
metrics alone, no traces needed). It applies under auto-instrumentation (`opentelemetry-instrument`).

| Declarative config key | Environment variable | Default | Controls |
|---|---|---|---|
| `send` | `CW_PLUGIN_RESPONSE_PEER_SEND` | `false` | The server side: return this service's name to callers. Turn it on for internal services; keep it off for services reachable from outside, because the header reaches every caller. |
| `read` | `CW_PLUGIN_RESPONSE_PEER_READ` | `true` | The client side: record the name the called service returned. |

The keys live in the [declarative configuration](https://github.com/open-telemetry/opentelemetry-configuration)
file named by `OTEL_CONFIG_FILE`:

```yaml
instrumentation/development:
  python:
    cloudwatch:
      response_peer:
        send: true                        # CW_PLUGIN_RESPONSE_PEER_SEND
        read: ${RESPONSE_PEER_READ:-true} # CW_PLUGIN_RESPONSE_PEER_READ; ${VAR} substitution works
```

- **Precedence:** the YAML key wins. A key that is absent (or null, or the file, section or `OTEL_CONFIG_FILE` is
  missing) falls back to the environment variable, and an unset environment variable to the default.
- **Values:** `true`/`false`, as a boolean or a string (case-insensitive). Anything else logs a warning and the next
  source applies.
- **Reading:** the file is read once, at start-up, with `opentelemetry-configuration` (the SDK's own loader) if it is
  installed, otherwise with PyYAML and the same `${VAR}`, `${VAR:-default}` and `$$` substitution rules. Neither
  package is a dependency of this plugin; with neither installed the file is ignored with a warning. A file that
  cannot be read or parsed logs one warning and the environment variables apply.
- The plugin registers a no-op `opentelemetry_instrumentor` entry point named `cloudwatch`, so that
  `opentelemetry-configuration` does not warn "Plugin 'cloudwatch' not found" for this section.

A side that is off installs nothing. A caller only learns a callee's name when the callee has `send` on.

- **Server:** every response carries `x-otel-service-name: <service.name>` (gRPC: the same key in the initial
  metadata), also for URLs excluded from tracing and for error responses. The name is the SDK resource's
  `service.name`; when it is unset (`unknown_service*`) no header is sent. Flask, Django, FastAPI, Starlette,
  raw ASGI and WSGI apps, Falcon, Pyramid, Tornado, aiohttp and gRPC (sync and asyncio) are supported.
- **Client:** the caller records the first comma-separated value of that header, if it matches
  `[A-Za-z0-9._-]{1,128}`, as `service.peer.name` on its CLIENT span, and on every metric the upstream HTTP client
  instrumentation records (`http.client.request.duration`, `http.client.duration`, request/response size). requests,
  urllib3, httpx (sync and async), aiohttp, urllib, the Tornado HTTP client and gRPC (sync and asyncio, spans
  only) are supported.
- **Span metrics** carry `service.peer.name` as a dimension, so each CLIENT series of
  `traces.span.metrics.*` is a service graph edge. Unsampled spans count too (see above).

The header is sent to every caller and holds only the service name. Responses produced by the server software
itself (for example a WSGI server's own 500 page or a gunicorn timeout) do not carry it. Libraries listed in
`OTEL_PYTHON_DISABLED_INSTRUMENTATIONS` are left alone. If the application calls an HTTP client instrumentor's
`instrument(response_hook=...)` itself, upstream ignores that call (the library is already instrumented); after
`uninstrument()` and `instrument()` with its own hooks, the peer name is no longer recorded for that library.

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

`CW_PLUGIN_GENAI_ENABLED=false` turns off the plugin's GenAI features (not span metrics or response peer). Plugin
log lines start with `CW-PLUGIN`.

## License

This project is licensed under the Apache-2.0 License. See [LICENSE](./LICENSE).
