# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Child process for test_genai_llama_index_e2e.py; not a test module.

Usage: ``python -I child_llama_index.py <instrumentor entry points, comma-separated, in load order> [stream]``.
Runs the real loader with this package's hooks and the given real upstream entry points (``llama_index``,
``bedrock`` for genai-bedrock, ``botocore``), then a LlamaIndex ``FunctionAgent`` over ``BedrockConverse``, inside
a SERVER span whose context is extracted from a ``baggage: session.id=S1`` request. The Bedrock client is a real
``bedrock-runtime`` client with dummy credentials and canned responses (no network): ``Converse`` responses from
``Stubber``, or with ``stream``, one ``ConverseStream`` event stream encoded by hand (``Stubber`` cannot return
one) that answers without the tool: the streamed tool-use path fails in ``llama-index-llms-bedrock-converse``
0.16 (``base.py``: ``current_tool_call["input"] += ...`` on a dict).
Prints the spans as JSON on stdout.
"""
import asyncio
import binascii
import json
import os
import struct
import sys

from opentelemetry import context, propagate, trace
from opentelemetry.instrumentation.auto_instrumentation import _load
from opentelemetry.instrumentation.distro import DefaultDistro
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # `-I` leaves this directory off sys.path

from child_e2e import _restrict_entry_points, hide_frameworks  # noqa: E402  pylint: disable=wrong-import-position

BEDROCK_MODEL_ID = "amazon.nova-lite-v1:0"
# Per model call: (input tokens, output tokens).
USAGE = [(11, 7), (23, 5)]
STREAM_USAGE = [(19, 6)]
ANSWER = "It is raining lightly in Seattle."


def _response(index, content, stop_reason):
    tokens_in, tokens_out = USAGE[index]
    return {
        "output": {"message": {"role": "assistant", "content": content}},
        "stopReason": stop_reason,
        "usage": {"inputTokens": tokens_in, "outputTokens": tokens_out, "totalTokens": tokens_in + tokens_out},
        "metrics": {"latencyMs": 1},
    }


def _stubbed_bedrock_client():
    """A real bedrock-runtime client whose ``converse`` calls ask for the tool, then answer."""
    # pylint: disable=import-outside-toplevel
    import botocore.session
    from botocore.stub import Stubber

    client = botocore.session.get_session().create_client(
        "bedrock-runtime", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )
    stubber = Stubber(client)
    tool_use = {"toolUse": {"toolUseId": "call_1", "name": "get_weather", "input": {"city": "Seattle"}}}
    stubber.add_response("converse", _response(0, [tool_use], "tool_use"))
    stubber.add_response("converse", _response(1, [{"text": ANSWER}], "end_turn"))
    stubber.activate()
    return client


async def _run(agent):
    return await agent.run(user_msg="What is the weather in Seattle?")  # the workflow needs a running loop


def _event_message(event_type, body):
    """One message of the AWS event stream encoding (prelude, headers, payload, CRC32s)."""

    def header(name, value):
        return struct.pack("B", len(name)) + name.encode() + b"\x07" + struct.pack(">H", len(value)) + value.encode()

    headers = header(":event-type", event_type) + header(":content-type", "application/json")
    headers += header(":message-type", "event")
    payload = json.dumps(body).encode()
    prelude = struct.pack(">II", 16 + len(headers) + len(payload), len(headers))
    message = prelude + struct.pack(">I", binascii.crc32(prelude)) + headers + payload
    return message + struct.pack(">I", binascii.crc32(message))


def _stream_events():
    """The answer, as ``ConverseStream`` events."""
    tokens_in, tokens_out = STREAM_USAGE[0]
    usage = {"inputTokens": tokens_in, "outputTokens": tokens_out, "totalTokens": tokens_in + tokens_out}
    events = [
        ("messageStart", {"role": "assistant"}),
        ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": ANSWER}}),
        ("contentBlockStop", {"contentBlockIndex": 0}),
        ("messageStop", {"stopReason": "end_turn"}),
        ("metadata", {"usage": usage, "metrics": {"latencyMs": 1}}),
    ]
    return b"".join(_event_message(event_type, body) for event_type, body in events)


class _RawStream:
    def __init__(self, data):
        self.data = data

    def stream(self, *args, **kwargs):
        yield self.data

    def read(self, *args, **kwargs):
        data, self.data = self.data, b""
        return data

    def close(self):
        pass


def _streaming_bedrock_client():
    """A real bedrock-runtime client whose one ``converse_stream`` call answers."""
    # pylint: disable=import-outside-toplevel
    import botocore.session
    from botocore.awsrequest import AWSResponse

    client = botocore.session.get_session().create_client(
        "bedrock-runtime", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )

    def before_send(request, **kwargs):  # returning a response skips the HTTP send
        headers = {"content-type": "application/vnd.amazon.eventstream"}
        return AWSResponse(request.url, 200, headers, _RawStream(_stream_events()))

    client.meta.events.register("before-send.bedrock-runtime.ConverseStream", before_send)
    return client


def _run_agent(streaming):
    # pylint: disable=import-outside-toplevel
    from llama_index.core.agent.workflow import FunctionAgent
    from llama_index.llms.bedrock_converse import BedrockConverse

    def get_weather(city: str) -> str:
        """Return the current weather for a city."""
        return f"light rain in {city}, 52F"

    llm = BedrockConverse(
        model=BEDROCK_MODEL_ID,
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        client=_streaming_bedrock_client() if streaming else _stubbed_bedrock_client(),
    )
    agent = FunctionAgent(name="weather_agent", tools=[get_weather], llm=llm, streaming=streaming)

    # As a WSGI/ASGI instrumentation does: extract with the global textmap, attach, start the SERVER span.
    token = context.attach(propagate.extract({"baggage": "session.id=S1"}))
    try:
        with trace.get_tracer("server").start_as_current_span("POST /invocations", kind=SpanKind.SERVER):
            response = asyncio.run(_run(agent))
    finally:
        context.detach(token)
    assert ANSWER in str(response), response


def _jsonable(value):
    return list(value) if isinstance(value, tuple) else value


def main():
    exporter = InMemorySpanExporter()
    provider = TracerProvider(resource=Resource.create({"service.name": "weather-agent"}))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    hide_frameworks("langchain", "strands")
    _restrict_entry_points(sys.argv[1].split(","))
    _load._load_instrumentors(DefaultDistro())

    trace.get_tracer("app").start_span("startup").end()  # outside any request
    _run_agent(streaming=sys.argv[2:] == ["stream"])

    spans = [
        {
            "name": span.name,
            "kind": span.kind.name,
            "scope": span.instrumentation_scope.name,
            "span_id": span.context.span_id,
            "parent_id": span.parent.span_id if span.parent else None,
            "attributes": {key: _jsonable(value) for key, value in span.attributes.items()},
            "resource": dict(span.resource.attributes),
        }
        for span in exporter.get_finished_spans()
    ]
    print(json.dumps({"spans": spans}))


if __name__ == "__main__":
    main()
