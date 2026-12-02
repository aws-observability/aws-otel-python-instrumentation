# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""``chat`` spans for OpenAI Agents SDK model calls made through ``LitellmModel`` or ``AnyLLMModel``, from the SDK's
generation spans (marked ``model_config["model_impl"]`` ``"litellm"`` / ``"any-llm"``), which the upstream processor
ignores. A small port of ADOT's ``_set_generation_attributes`` and ``_GenAIMessageNormalizer``. Imported only while
the upstream instrumentation is instrumenting, so ``agents`` and util-genai are installed.

- The SDK calls processors in registration order, and the loader registers the upstream one before the plugin's post
  hook, so a span the upstream processor holds an invocation for (an upstream that handles generation spans) is
  skipped.
- The invocation starts in ``on_span_start``, in the model call's context: util-genai parents it on the current span
  (upstream's attached ``invoke_agent``) and attaches it, so HTTP spans nest under it and a util-genai inference
  inside it is suppressed into it.
- Content is set only when util-genai captures content; the SDK records it only with
  ``trace_include_sensitive_data``.
- Known limit: app code that consumes ``Model.stream_response`` itself and abandons it without ``aclose()`` has the
  generator finalized on another task, so util-genai's detach fails and the ``chat`` context stays current.
  ``Runner.run`` and ``Runner.run_streamed`` are unaffected: ``Runner`` closes streams with ``aclosing``
  (``run_internal/run_loop.py``).
"""

import json
import weakref
from collections.abc import Mapping
from typing import Any, Callable, List, Optional, Tuple

from agents.tracing import Span, Trace, TracingProcessor, add_trace_processor
from agents.tracing.span_data import GenerationSpanData
from plugins.opentelemetry.cloudwatch.genai._settings import get_logger
from plugins.opentelemetry.cloudwatch.genai.openai_agents import upstream_instrumented, warn_unreadable
from plugins.opentelemetry.cloudwatch.version import __version__

from opentelemetry.semconv.attributes.error_attributes import ErrorTypeValues
from opentelemetry.util.genai.completion_hook import load_completion_hook
from opentelemetry.util.genai.handler import TelemetryHandler
from opentelemetry.util.genai.invocation import InferenceInvocation
from opentelemetry.util.genai.types import (
    Error,
    FunctionToolDefinition,
    InputMessage,
    MessagePart,
    OutputMessage,
    ReasoningPart,
    TextPart,
    ToolCallRequestPart,
    ToolCallResponsePart,
)

SCOPE_NAME = "cloudwatch.plugin.otel.genai.openai_agents"
MODEL_IMPLS = frozenset(("litellm", "any-llm"))
# LiteLLM model prefix or any-llm provider name -> gen_ai.provider.name (GenAiProviderNameValues)
PROVIDERS = {
    "bedrock": "aws.bedrock",
    "anthropic": "anthropic",
    "openai": "openai",
    "vertex_ai": "gcp.vertex_ai",
    "vertexai": "gcp.vertex_ai",  # any-llm's name
    "gemini": "gcp.gemini",
}


def _provider(model: Any, model_config: Mapping) -> Optional[str]:
    """From any-llm's ``provider`` (unknown names kept), else from the LiteLLM model prefix (unknown ones unset)."""
    if model_config.get("model_impl") == "any-llm" and model_config.get("provider"):
        name = str(model_config["provider"]).lower()
        return PROVIDERS.get(name, name)
    prefix, slash, _ = str(model or "").partition("/")
    return PROVIDERS.get(prefix.lower()) if slash else None


def _arguments(arguments: Any) -> Any:
    if isinstance(arguments, str):
        try:
            return json.loads(arguments)
        except ValueError:
            pass
    return arguments


def _text_parts(content: Any) -> List[MessagePart]:
    """A chat-completions ``content`` (a string or a list of parts), or a Responses message's content: its text and
    refusal parts. Other parts (images, files, audio) are dropped."""
    if isinstance(content, str):
        return [TextPart(content=content)] if content else []
    parts: List[MessagePart] = []
    for part in content if isinstance(content, list) else ():
        if isinstance(part, Mapping) and part.get("type") in ("text", "input_text", "output_text") and part.get("text"):
            parts.append(TextPart(content=str(part["text"])))
        elif isinstance(part, Mapping) and part.get("type") == "refusal" and part.get("refusal"):
            parts.append(TextPart(content=str(part["refusal"])))
    return parts


def _tool_calls(tool_calls: Any) -> List[MessagePart]:
    parts: List[MessagePart] = []
    for call in tool_calls if isinstance(tool_calls, list) else ():
        function = call.get("function") if isinstance(call, Mapping) else None
        if isinstance(function, Mapping):
            parts.append(
                ToolCallRequestPart(
                    arguments=_arguments(function.get("arguments")),
                    name=str(function.get("name") or ""),
                    id=call.get("id"),
                )
            )
    return parts


def _chat_parts(message: Mapping) -> List[MessagePart]:
    """A chat-completions message's reasoning (LiteLLM's ``reasoning_content``), text, refusal and tool calls."""
    parts: List[MessagePart] = []
    reasoning = message.get("reasoning_content")
    if isinstance(reasoning, str) and reasoning:
        parts.append(ReasoningPart(content=reasoning))
    parts.extend(_text_parts(message.get("content")))
    if message.get("refusal"):
        parts.append(TextPart(content=str(message["refusal"])))
    return parts + _tool_calls(message.get("tool_calls"))


def _response_parts(items: Any) -> List[MessagePart]:
    """The output items of a Responses ``Response`` (what a streamed call records): messages, function calls and
    reasoning summaries."""
    parts: List[MessagePart] = []
    for item in items if isinstance(items, list) else ():
        kind = item.get("type") if isinstance(item, Mapping) else None
        if kind == "message":
            parts.extend(_text_parts(item.get("content")))
        elif kind == "function_call":
            name = str(item.get("name") or "")
            parts.append(
                ToolCallRequestPart(arguments=_arguments(item.get("arguments")), name=name, id=item.get("call_id"))
            )
        elif kind == "reasoning":
            for summary in item.get("summary") or ():
                if isinstance(summary, Mapping) and summary.get("text"):
                    parts.append(ReasoningPart(content=str(summary["text"])))
    return parts


def input_messages(items: Any) -> Tuple[List[MessagePart], List[InputMessage]]:
    """``(system instructions, input messages)`` from the chat-completions messages the SDK sends (``input``)."""
    system: List[MessagePart] = []
    messages: List[InputMessage] = []
    for item in items if isinstance(items, list) else ():
        role = item.get("role") if isinstance(item, Mapping) else None
        if role in ("system", "developer"):
            system.extend(_text_parts(item.get("content")))
        elif role == "tool":
            response = ToolCallResponsePart(response=item.get("content"), id=item.get("tool_call_id"))
            messages.append(InputMessage(role="tool", parts=[response]))
        elif role in ("user", "assistant"):
            messages.append(InputMessage(role=role, parts=_chat_parts(item)))
    return system, messages


def output_message(items: Any) -> Optional[OutputMessage]:
    """From ``output``: one chat-completions message, or (streamed) a Responses ``Response``
    (``populate_generation_span``). The SDK records no finish reason, so it is ``tool_call`` when the model asked for
    a tool, else ``stop``, as ADOT does."""
    parts: List[MessagePart] = []
    for item in items if isinstance(items, list) else ():
        if isinstance(item, Mapping) and item.get("object") == "response":
            parts.extend(_response_parts(item.get("output")))
        elif isinstance(item, Mapping):
            parts.extend(_chat_parts(item))
    if not parts:
        return None
    reason = "tool_call" if any(isinstance(part, ToolCallRequestPart) for part in parts) else "stop"
    return OutputMessage(role="assistant", parts=parts, finish_reason=reason)


def tool_definitions(tools: Any) -> Optional[List[FunctionToolDefinition]]:
    """From the chat-completions tools the SDK sends (``{"type": "function", "function": {...}}``)."""
    definitions = []
    for tool in tools if isinstance(tools, list) else ():
        function = tool.get("function") if isinstance(tool, Mapping) else None
        if isinstance(function, Mapping) and function.get("name"):
            definitions.append(
                FunctionToolDefinition(
                    name=str(function["name"]),
                    description=function.get("description"),
                    parameters=function.get("parameters"),
                )
            )
    return definitions or None


def _record(invocation: InferenceInvocation, data: GenerationSpanData) -> None:
    usage = data.usage if isinstance(data.usage, Mapping) else {}
    # The SDK records 0 tokens when LiteLLM or any-llm reports no usage, so all-zero usage is no usage (as in ADOT).
    if usage.get("input_tokens") or usage.get("output_tokens"):
        invocation.input_tokens = usage.get("input_tokens")
        invocation.output_tokens = usage.get("output_tokens")
    if not invocation.should_capture_content:
        return
    output = output_message(data.output)
    invocation.system_instruction, invocation.input_messages = input_messages(data.input)
    invocation.output_messages = [output] if output is not None else []
    invocation.tool_definitions = tool_definitions(data.tools)


# CW-PLUGIN-WORKAROUND(retire-when: open-telemetry/opentelemetry-python-genai#1161 is fixed, so the upstream
# processor emits chat spans for LiteLLM/any-llm generation spans; the guard then skips every span)
class GenerationSpanProcessor(TracingProcessor):
    """Makes a ``chat`` span for each LiteLLM or any-llm generation span the upstream processor does not handle.

    ``upstream_invocations`` returns the upstream processor's in-flight invocations, None while it is not
    instrumenting (then nothing is recorded), or raises LookupError when they cannot be read: the plugin then stops
    recording for the process, after one warning, rather than risk a second span per model call. With
    ``skip_litellm`` (OpenLLMetry's LiteLLM instrumentation installed), LiteLLM calls are left to it."""

    def __init__(
        self,
        handler: TelemetryHandler,
        upstream_invocations: Callable[[], Optional[Mapping]],
        skip_litellm: bool = False,
    ) -> None:
        self._handler = handler
        self._upstream_invocations = upstream_invocations
        self._model_impls = MODEL_IMPLS - {"litellm"} if skip_litellm else MODEL_IMPLS
        # SDK span -> its invocation, until the span ends; as the upstream processor keeps them.
        self._invocations: "weakref.WeakKeyDictionary[Span[Any], InferenceInvocation]" = weakref.WeakKeyDictionary()
        self.off = False

    def on_trace_start(self, trace: Trace) -> None:
        pass

    def on_trace_end(self, trace: Trace) -> None:
        pass

    def on_span_start(self, span: Span[Any]) -> None:
        data = span.span_data
        if self.off or not isinstance(data, GenerationSpanData):
            return
        model_config = data.model_config if isinstance(data.model_config, Mapping) else {}
        if model_config.get("model_impl") not in self._model_impls:
            return
        try:
            upstream = self._upstream_invocations()
        except LookupError:
            # `uninstrument` clears `_processor` before the instrumented flag: unreadable only while instrumenting.
            if upstream_instrumented():
                self.off = True
                warn_unreadable()
            return
        if upstream is None or span in upstream:
            return
        provider = _provider(data.model, model_config)
        # util-genai skips a None provider (start attributes and `_get_attributes` drop None values).
        self._invocations[span] = self._handler.inference(provider, request_model=data.model)  # type: ignore[arg-type]

    def on_span_end(self, span: Span[Any]) -> None:
        invocation = self._invocations.pop(span, None)
        if invocation is None:
            return
        try:
            _record(invocation, span.span_data)
        except Exception:  # pylint: disable=broad-exception-caught
            get_logger().debug("OpenAI Agents generation span not recorded in full", exc_info=True)
        # The SDK's SpanError is a mapping, not an exception (as the upstream processor handles it).
        error = span.error
        if error:
            message = error.get("message") if isinstance(error, Mapping) else None
            invocation.fail(Error(message=str(message or error), type=ErrorTypeValues.OTHER.value))
        else:
            invocation.stop()

    def shutdown(self) -> None:
        for invocation in list(self._invocations.values()):
            try:
                invocation.stop()
            except Exception:  # pylint: disable=broad-exception-caught
                pass
        self._invocations.clear()

    def force_flush(self) -> None:
        pass


def register(upstream_invocations: Callable[[], Optional[Mapping]], skip_litellm: bool) -> GenerationSpanProcessor:
    """Builds the processor, with a util-genai handler on the global providers (as the loader instruments), and adds
    it with the SDK's public ``add_trace_processor``, after the upstream one."""
    handler = TelemetryHandler(
        completion_hook=load_completion_hook(),
        instrumentation_scope_name=SCOPE_NAME,
        instrumentation_scope_version=__version__,
    )
    processor = GenerationSpanProcessor(handler, upstream_invocations, skip_litellm)
    add_trace_processor(processor)
    return processor
