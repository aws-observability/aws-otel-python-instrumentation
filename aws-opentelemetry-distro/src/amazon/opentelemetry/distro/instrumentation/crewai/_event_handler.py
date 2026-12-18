# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
# pylint: disable=too-many-lines

import hashlib
import re
import sys
import unicodedata
import weakref
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Optional, Tuple

from amazon.opentelemetry.distro.instrumentation.common.instrumentation_utils import (
    GEN_AI_WORKFLOW_NAME,
    OPERATION_INVOKE_WORKFLOW,
    PROVIDER_MAP,
    DictWithLock,
    content_to_parts,
    first_not_none,
    get_value,
    serialize_to_json_string,
    skip_instrumentation_if_suppressed,
    to_tool_attribute_value,
    try_detach,
)
from opentelemetry import context, trace
from opentelemetry.semconv._incubating.attributes.gen_ai_attributes import (
    GEN_AI_AGENT_DESCRIPTION,
    GEN_AI_AGENT_ID,
    GEN_AI_AGENT_NAME,
    GEN_AI_INPUT_MESSAGES,
    GEN_AI_OPERATION_NAME,
    GEN_AI_OUTPUT_MESSAGES,
    GEN_AI_PROVIDER_NAME,
    GEN_AI_REQUEST_CHOICE_COUNT,
    GEN_AI_REQUEST_FREQUENCY_PENALTY,
    GEN_AI_REQUEST_MAX_TOKENS,
    GEN_AI_REQUEST_MODEL,
    GEN_AI_REQUEST_PRESENCE_PENALTY,
    GEN_AI_REQUEST_SEED,
    GEN_AI_REQUEST_STOP_SEQUENCES,
    GEN_AI_REQUEST_STREAM,
    GEN_AI_REQUEST_TEMPERATURE,
    GEN_AI_REQUEST_TOP_K,
    GEN_AI_REQUEST_TOP_P,
    GEN_AI_RESPONSE_FINISH_REASONS,
    GEN_AI_RESPONSE_ID,
    GEN_AI_RESPONSE_MODEL,
    GEN_AI_SYSTEM_INSTRUCTIONS,
    GEN_AI_TOOL_CALL_ARGUMENTS,
    GEN_AI_TOOL_CALL_RESULT,
    GEN_AI_TOOL_DEFINITIONS,
    GEN_AI_TOOL_DESCRIPTION,
    GEN_AI_TOOL_NAME,
    GEN_AI_TOOL_TYPE,
    GEN_AI_USAGE_CACHE_CREATION_INPUT_TOKENS,
    GEN_AI_USAGE_CACHE_READ_INPUT_TOKENS,
    GEN_AI_USAGE_INPUT_TOKENS,
    GEN_AI_USAGE_OUTPUT_TOKENS,
    GEN_AI_USAGE_REASONING_OUTPUT_TOKENS,
    GenAiOperationNameValues,
)
from opentelemetry.semconv.attributes.error_attributes import ERROR_TYPE, ErrorTypeValues
from opentelemetry.trace import SpanKind, Status, StatusCode

if TYPE_CHECKING:
    from crewai.agents.agent_builder.base_agent import BaseAgent
    from crewai.crew import Crew
    from crewai.events.base_events import BaseEvent
    from crewai.events.types.agent_events import (
        AgentExecutionCompletedEvent,
        AgentExecutionErrorEvent,
        AgentExecutionStartedEvent,
        LiteAgentExecutionCompletedEvent,
        LiteAgentExecutionErrorEvent,
        LiteAgentExecutionStartedEvent,
    )
    from crewai.events.types.crew_events import (
        CrewKickoffCompletedEvent,
        CrewKickoffFailedEvent,
        CrewKickoffStartedEvent,
    )
    from crewai.events.types.llm_events import LLMCallCompletedEvent, LLMCallFailedEvent, LLMCallStartedEvent
    from crewai.events.types.tool_usage_events import ToolUsageErrorEvent, ToolUsageFinishedEvent, ToolUsageStartedEvent
    from crewai.llms.base_llm import BaseLLM
    from crewai.tools.tool_usage import ToolUsage
    from crewai.types.usage_metrics import UsageMetrics

# The call ID and tools of the LLM call emitting its started event
_llm_call_tools: ContextVar[Optional[Tuple[str, Optional[list]]]] = ContextVar("crewai_llm_call_tools", default=None)


@dataclass
class _SpanEntry:
    span: trace.Span
    token: Any
    root_event_id: str
    # older CrewAI versions only expose cumulative token usage, so retain the
    # starting counts to calculate this LLM call's usage when the span ends
    initial_token_usage: Tuple[int, int] = (0, 0)


class _EventBusEmitWrapper:
    """Wrapper for crewai_event_bus.emit that runs our event handler synchronously."""

    def __init__(self, event_handler: "OpenTelemetryEventHandler"):
        self._event_handler = event_handler

    def __call__(self, wrapped, instance, args, kwargs) -> Any:
        # pylint: disable=import-outside-toplevel
        from crewai.events.base_events import BaseEvent
        from crewai.events.types.tool_usage_events import ToolUsageStartedEvent

        event = args[1] if len(args) > 1 else kwargs.get("event")
        source = args[0] if args else kwargs.get("source")

        if isinstance(event, ToolUsageStartedEvent):
            self._event_handler._maybe_end_pending_llm_span_for_tool_call(source, event)

        result = wrapped(*args, **kwargs)
        if not isinstance(event, BaseEvent):
            return result

        self._event_handler._handle_event(source, event)
        return result


class _EmitCallStartedEventWrapper:
    """Wrapper for BaseLLM._emit_call_started_event that keeps the tools the LLM call sends."""

    # BaseLLM._emit_call_started_event builds LLMCallStartedEvent with tools=to_serializable(tools), which replaces
    # values two levels inside each tool's parameters with repr(). That can't always be reversed: since CrewAI 1.15.46
    # an authored string such as the pattern "[a-z]+" and a repr() of a list look alike. Our event handler runs
    # synchronously inside the method (see _EventBusEmitWrapper), so it reads the tools as sent instead.

    # CrewAI runs event listeners in a copy of the emitting context, so an LLM call a listener starts sees these tools
    # too: the call ID tells them apart.

    def __call__(self, wrapped, instance, args, kwargs) -> Any:
        try:
            from crewai.llms.base_llm import get_current_call_id  # pylint: disable=import-outside-toplevel

            call_id = get_current_call_id()
        except Exception:  # pylint: disable=broad-exception-caught
            # Without the call ID, keep nothing: chat spans fall back to LLMCallStartedEvent.tools
            return wrapped(*args, **kwargs)
        tools = kwargs["tools"] if "tools" in kwargs else args[1] if len(args) > 1 else None
        token = _llm_call_tools.set((call_id, tools))
        try:
            return wrapped(*args, **kwargs)
        finally:
            _llm_call_tools.reset(token)


class OpenTelemetryEventHandler:

    def __init__(self, tracer: trace.Tracer) -> None:  # pylint: disable=too-many-locals
        # pylint: disable=import-outside-toplevel
        # CrewAI lets users run an agent with Agent.kickoff() without it belonging to a Crew. Those runs emit
        # LiteAgentExecution* events instead of AgentExecution* events, see:
        # https://docs.crewai.com/v1.15.35/en/concepts/agents#direct-agent-interaction-with-kickoff
        # TODO: crewai 2.0 removes the deprecated LiteAgent class. When adding crewai 2.x support, check
        # whether Agent.kickoff() still emits these events (or renamed them) and update these handlers.
        from crewai.events.types.agent_events import (
            AgentExecutionCompletedEvent,
            AgentExecutionErrorEvent,
            AgentExecutionStartedEvent,
            LiteAgentExecutionCompletedEvent,
            LiteAgentExecutionErrorEvent,
            LiteAgentExecutionStartedEvent,
        )
        from crewai.events.types.crew_events import (
            CrewKickoffCompletedEvent,
            CrewKickoffFailedEvent,
            CrewKickoffStartedEvent,
        )
        from crewai.events.types.llm_events import LLMCallCompletedEvent, LLMCallFailedEvent, LLMCallStartedEvent
        from crewai.events.types.tool_usage_events import (
            ToolUsageErrorEvent,
            ToolUsageFinishedEvent,
            ToolUsageStartedEvent,
        )

        self._tracer = tracer
        self.keeps_llm_call_tools = False
        # a map of every event's id to its span. If the event does not
        # create a span, then it's mapped to the span created by its nearest ancestor event
        self._event_id_to_span = DictWithLock()
        # maps each task or agent ID to the started event ID of its unfinished LLM call
        self._task_or_agent_id_to_started_llm_event_id = DictWithLock()
        # maps id() of a ToolUsage that will retry a failed tool call to the started event ID of that call's span
        self._retrying_tool_usage_id_to_started_event_id = DictWithLock()
        self._event_type_handlers: Dict[type, Any] = {
            CrewKickoffStartedEvent: self._on_crew_start,
            CrewKickoffCompletedEvent: self._on_crew_completed,
            CrewKickoffFailedEvent: self._on_crew_failed,
            AgentExecutionStartedEvent: self._on_agent_start,
            AgentExecutionCompletedEvent: self._on_agent_completed,
            AgentExecutionErrorEvent: self._on_agent_failed,
            ToolUsageStartedEvent: self._on_tool_start,
            ToolUsageFinishedEvent: self._on_tool_finished,
            ToolUsageErrorEvent: self._on_tool_error,
            LLMCallStartedEvent: self._on_llm_start,
            LLMCallCompletedEvent: self._on_llm_completed,
            LLMCallFailedEvent: self._on_llm_failed,
            LiteAgentExecutionStartedEvent: self._on_lite_agent_started,
            LiteAgentExecutionCompletedEvent: self._on_lite_agent_completed,
            LiteAgentExecutionErrorEvent: self._on_lite_agent_error,
        }

    @skip_instrumentation_if_suppressed
    def _handle_event(self, source: Any, event: "BaseEvent") -> None:
        handler = self._event_type_handlers.get(type(event))
        if handler:
            handler(source, event)
        else:
            event_id = getattr(event, "event_id", None)
            parent_event_id = getattr(event, "parent_event_id", None)
            parent_entry = self._event_id_to_span.get(parent_event_id) if parent_event_id else None
            if parent_entry is None and (source_id := getattr(source, "id", None)):
                parent_entry = self._event_id_to_span.get(str(source_id))
            if event_id and parent_entry:
                self._event_id_to_span.put(event_id, parent_entry)

    def _on_crew_start(  # pylint: disable=too-many-locals,too-many-branches
        self, source: "Crew", event: "CrewKickoffStartedEvent"
    ) -> None:
        crew_name = getattr(source, "name", None)
        span_name = f"{OPERATION_INVOKE_WORKFLOW} {crew_name}" if crew_name else OPERATION_INVOKE_WORKFLOW
        attributes: Dict[str, Any] = {
            GEN_AI_OPERATION_NAME: OPERATION_INVOKE_WORKFLOW,
        }
        if crew_name:
            attributes[GEN_AI_WORKFLOW_NAME] = crew_name
        if hasattr(source, "id"):
            attributes[GEN_AI_AGENT_ID] = str(source.id)

        seen_tool_ids = set()
        crew_tool_definitions = []

        agents = getattr(source, "agents", [])
        if agents:
            for agent in agents:
                tools = getattr(agent, "tools", []) or []

                # Resolve names separately for this agent's tool list.
                tool_definitions = self._extract_tool_definitions(tools)

                for tool_index, tool in enumerate(tools):
                    tool_id = id(tool)

                    # The same tool object may be shared by several agents or tasks.
                    if tool_id in seen_tool_ids:
                        continue

                    seen_tool_ids.add(tool_id)
                    tool_definition = tool_definitions[tool_index]
                    crew_tool_definitions.append(tool_definition)

        tasks = getattr(source, "tasks", [])
        if tasks:
            for task in tasks:
                tools = getattr(task, "tools", []) or []

                # Resolve names separately for this task's tool list.
                tool_definitions = self._extract_tool_definitions(tools)

                for tool_index, tool in enumerate(tools):
                    tool_id = id(tool)

                    # Skip tool objects already added from an agent or another task.
                    if tool_id in seen_tool_ids:
                        continue

                    seen_tool_ids.add(tool_id)
                    tool_definition = tool_definitions[tool_index]
                    crew_tool_definitions.append(tool_definition)

        if crew_tool_definitions:
            attributes[GEN_AI_TOOL_DEFINITIONS] = serialize_to_json_string(crew_tool_definitions, max_depth=sys.maxsize)

        self._start_span(
            span_name,
            event.event_id,
            attributes,
            event.parent_event_id,
            root_event_id=event.event_id,
        )
        crew_entry = self._event_id_to_span.get(event.event_id)
        if crew_entry:
            if crew_id := getattr(source, "id", None):
                self._event_id_to_span.put(str(crew_id), crew_entry)
            for task in getattr(source, "tasks", None) or []:
                if task_id := getattr(task, "id", None):
                    self._event_id_to_span.put(str(task_id), crew_entry)

    def _on_crew_completed(self, source: "Crew", event: "CrewKickoffCompletedEvent") -> None:
        crew_entry = self._event_id_to_span.get(event.started_event_id)
        if crew_entry is None and (crew_id := getattr(source, "id", None)):
            crew_entry = self._event_id_to_span.get(str(crew_id))
        self._end_spans_for_root_event(crew_entry.root_event_id if crew_entry else event.started_event_id)

    def _on_crew_failed(self, source: "Crew", event: "CrewKickoffFailedEvent") -> None:
        crew_entry = self._event_id_to_span.get(event.started_event_id)
        if crew_entry is None and (crew_id := getattr(source, "id", None)):
            crew_entry = self._event_id_to_span.get(str(crew_id))
        self._end_spans_for_root_event(
            crew_entry.root_event_id if crew_entry else event.started_event_id,
            error=getattr(event, "error", None),
        )

    def _on_agent_start(  # pylint: disable=too-many-branches
        self, source: "BaseAgent", event: "AgentExecutionStartedEvent"  # pylint: disable=unused-argument
    ) -> None:
        agent = getattr(event, "agent", None)
        agent_role = getattr(agent, "role", None) if agent else None
        span_name = (
            f"{GenAiOperationNameValues.INVOKE_AGENT.value} {agent_role}"
            if agent_role
            else GenAiOperationNameValues.INVOKE_AGENT.value
        )
        attributes: Dict[str, Any] = {
            GEN_AI_OPERATION_NAME: GenAiOperationNameValues.INVOKE_AGENT.value,
        }
        if agent:
            if agent_role:
                attributes[GEN_AI_AGENT_NAME] = agent_role
            if hasattr(agent, "id"):
                attributes[GEN_AI_AGENT_ID] = str(agent.id)
            goal = getattr(agent, "goal", None)
            if goal:
                attributes[GEN_AI_AGENT_DESCRIPTION] = goal

            llm = getattr(agent, "llm", None)
            provider, model = self._extract_provider_and_model(llm)
            if provider:
                attributes[GEN_AI_PROVIDER_NAME] = provider
            if model:
                attributes[GEN_AI_REQUEST_MODEL] = model
            if llm:
                self._set_llm_request_span_attributes(attributes, llm)

        task_prompt = getattr(event, "task_prompt", None)
        if task_prompt:
            attributes[GEN_AI_INPUT_MESSAGES] = serialize_to_json_string(
                [{"role": "user", "parts": content_to_parts(task_prompt)}]
            )

        # AgentExecutionStartedEvent.tools only has the agent's configured tools. CrewAI creates the agent executor
        # for this execution before emitting the event, with every tool its LLM calls receive: the task's (or
        # agent's) tools plus those CrewAI adds, such as delegation, code execution, and MCP tools.
        executor = getattr(agent, "agent_executor", None)
        tool_defs = self._extract_tool_definitions(getattr(executor, "tools", None) or [])
        if tool_defs:
            attributes[GEN_AI_TOOL_DEFINITIONS] = serialize_to_json_string(tool_defs, max_depth=sys.maxsize)

        self._start_span(span_name, event.event_id, attributes, self._get_parent_event_id(event))
        if agent_entry := self._event_id_to_span.get(event.event_id):
            self._event_id_to_span.put(self._get_task_or_agent_id(event), agent_entry)

    def _on_agent_completed(
        self, source: "BaseAgent", event: "AgentExecutionCompletedEvent"  # pylint: disable=unused-argument
    ) -> None:
        attrs: Dict[str, Any] = {}
        output = getattr(event, "output", None)
        if output:
            attrs[GEN_AI_OUTPUT_MESSAGES] = serialize_to_json_string(
                [{"role": "assistant", "parts": content_to_parts(output), "finish_reason": "stop"}]
            )
        task_or_agent_id = self._get_task_or_agent_id(event)
        self._end_span(
            task_or_agent_id if self._event_id_to_span.get(task_or_agent_id) else event.started_event_id,
            attrs,
        )

    def _on_agent_failed(
        self, source: "BaseAgent", event: "AgentExecutionErrorEvent"
    ) -> None:  # pylint: disable=unused-argument
        task_or_agent_id = self._get_task_or_agent_id(event)
        self._end_span(
            task_or_agent_id if self._event_id_to_span.get(task_or_agent_id) else event.started_event_id,
            error=getattr(event, "error", None),
        )

    # LiteAgent will be deprecated starting in version 2.0.0
    # https://github.com/crewAIInc/crewAI/blob/main/lib/crewai/src/crewai/lite_agent.py
    #
    # LiteAgent exists so you can invoke an agent without building a Crew or a Task.
    # It is only used by Agent.kickoff().
    # They carry less than crew agent events (no task, agent info as a plain dict), so this span is started
    # as its own root and paired with its end event by started_event_id.
    def _on_lite_agent_started(  # pylint: disable=too-many-branches,too-many-locals
        self, source: "BaseAgent", event: "LiteAgentExecutionStartedEvent"
    ) -> None:
        agent = source
        agent_role = getattr(agent, "role", None) if agent else None
        span_name = (
            f"{GenAiOperationNameValues.INVOKE_AGENT.value} {agent_role}"
            if agent_role
            else GenAiOperationNameValues.INVOKE_AGENT.value
        )
        attributes: Dict[str, Any] = {
            GEN_AI_OPERATION_NAME: GenAiOperationNameValues.INVOKE_AGENT.value,
        }
        if agent:
            if agent_role:
                attributes[GEN_AI_AGENT_NAME] = agent_role
            if hasattr(agent, "id"):
                attributes[GEN_AI_AGENT_ID] = str(agent.id)
            goal = getattr(agent, "goal", None)
            if goal:
                attributes[GEN_AI_AGENT_DESCRIPTION] = goal

            llm = getattr(agent, "llm", None)
            provider, model = self._extract_provider_and_model(llm)
            if provider:
                attributes[GEN_AI_PROVIDER_NAME] = provider
            if model:
                attributes[GEN_AI_REQUEST_MODEL] = model
            if llm:
                self._set_llm_request_span_attributes(attributes, llm)

        messages = getattr(event, "messages", None)
        if messages:
            if isinstance(messages, str):
                messages = [{"role": "user", "content": messages}]
            attributes[GEN_AI_INPUT_MESSAGES] = serialize_to_json_string(
                [self._to_input_message(m) for m in messages if isinstance(m, dict)]
            )

        # LiteAgentExecutionStartedEvent.tools has every tool the kickoff's LLM calls receive
        tools = first_not_none(getattr(event, "tools", None), getattr(agent, "tools", None)) or []
        tool_defs = self._extract_tool_definitions(tools)
        if tool_defs:
            attributes[GEN_AI_TOOL_DEFINITIONS] = serialize_to_json_string(tool_defs, max_depth=sys.maxsize)

        # Agent.kickoff() runs an agent on its own, without a Crew or Task, and emits LiteAgentExecution* events:
        # https://docs.crewai.com/v1.15.35/en/concepts/agents#direct-agent-interaction-with-kickoff
        # Unlike _on_agent_start, this passes its own root_event_id so _end_spans_for_root_event ends this span and
        # its children when the kickoff completes. When kickoff() runs inside a crew (from a tool or a Task string
        # guardrail), inheriting the crew's root would leave this span open until the crew ends.
        self._start_span(
            span_name, event.event_id, attributes, self._get_parent_event_id(event), root_event_id=event.event_id
        )
        # like _on_agent_start, so events that lose their CrewAI parent (e.g. native tool calls) still find this span
        if agent_entry := self._event_id_to_span.get(event.event_id):
            if agent_id := getattr(source, "id", None):
                self._event_id_to_span.put(str(agent_id), agent_entry)

    def _on_lite_agent_completed(
        self, source: "BaseAgent", event: "LiteAgentExecutionCompletedEvent"  # pylint: disable=unused-argument
    ) -> None:
        output = getattr(event, "output", None)
        agent_entry = self._event_id_to_span.get(event.started_event_id)
        if output and agent_entry:
            agent_entry.span.set_attribute(
                GEN_AI_OUTPUT_MESSAGES,
                serialize_to_json_string(
                    [{"role": "assistant", "parts": content_to_parts(output), "finish_reason": "stop"}]
                ),
            )
        # like _on_crew_completed, end by the entry's root: if CrewAI mis-pairs this event with a child start left
        # open on its scope stack, started_event_id is that child's ID, whose root is still this agent span
        self._end_spans_for_root_event(agent_entry.root_event_id if agent_entry else event.started_event_id)

    def _on_lite_agent_error(
        self, source: "BaseAgent", event: "LiteAgentExecutionErrorEvent"
    ) -> None:  # pylint: disable=unused-argument
        agent_entry = self._event_id_to_span.get(event.started_event_id)
        self._end_spans_for_root_event(
            agent_entry.root_event_id if agent_entry else event.started_event_id,
            error=getattr(event, "error", None),
        )

    def _on_tool_start(self, source: "ToolUsage", event: "ToolUsageStartedEvent") -> None:
        # a retry of a failed tool call continues the span started by the first attempt
        # pending is the tuple _on_tool_error stored: (weakref to the ToolUsage, started event ID, next run_attempts)
        pending = self._retrying_tool_usage_id_to_started_event_id.pop(id(source))
        # pending[0]() dereferences the weakref: it returns the ToolUsage that failed, or None if it was freed. A new
        # ToolUsage can reuse a freed one's id(), so `is source` checks it is the same object, not just the same id().
        # pending[2] is the failed attempt's run_attempts + 1, the run_attempts of its retry's started event.
        if pending and pending[0]() is source and pending[2] == event.run_attempts:
            if retried_entry := self._event_id_to_span.pop(pending[1]):
                self._event_id_to_span.put(event.event_id, retried_entry)
                return

        tool_name = event.tool_name
        span_name = (
            f"{GenAiOperationNameValues.EXECUTE_TOOL.value} {tool_name}"
            if tool_name
            else GenAiOperationNameValues.EXECUTE_TOOL.value
        )
        attributes: Dict[str, Any] = {
            GEN_AI_OPERATION_NAME: GenAiOperationNameValues.EXECUTE_TOOL.value,
            GEN_AI_TOOL_TYPE: "function",
        }
        if tool_name:
            attributes[GEN_AI_TOOL_NAME] = tool_name

        desc = self._find_tool_description(source, event, tool_name)
        if desc:
            attributes[GEN_AI_TOOL_DESCRIPTION] = desc

        agent = first_not_none(getattr(source, "agent", None), self._get_event_agent(event))
        if agent:
            llm = getattr(agent, "llm", None)
            provider, model = self._extract_provider_and_model(llm)
            if provider:
                attributes[GEN_AI_PROVIDER_NAME] = provider
            if model:
                attributes[GEN_AI_REQUEST_MODEL] = model

        if event.tool_args:
            attributes[GEN_AI_TOOL_CALL_ARGUMENTS] = to_tool_attribute_value(event.tool_args)

        self._start_span(
            span_name,
            event.event_id,
            attributes,
            self._get_parent_event_id(event),
        )

    def _on_tool_finished(
        self, source: "ToolUsage", event: "ToolUsageFinishedEvent"
    ) -> None:  # pylint: disable=unused-argument
        attrs: Dict[str, Any] = {}
        output = getattr(event, "output", None)
        if output is not None:
            attrs[GEN_AI_TOOL_CALL_RESULT] = to_tool_attribute_value(output)
        self._end_span(event.started_event_id, attrs)

    def _on_tool_error(self, source: "ToolUsage", event: "ToolUsageErrorEvent") -> None:
        entry = self._event_id_to_span.get(event.started_event_id)
        if entry and self._tool_usage_will_retry(source, event):
            # keep the span open so it covers every attempt. The retry's finished or error event ends it, or if the
            # retry never starts (no started event follows), the span ends when its crew or agent ends.
            # record this attempt's error on the span, so a retry that succeeds still shows the failure
            if isinstance(event.error, BaseException):
                entry.span.record_exception(event.error)
            self._retrying_tool_usage_id_to_started_event_id.put(
                id(source), (weakref.ref(source), event.started_event_id, event.run_attempts + 1)
            )
            return
        self._end_span(event.started_event_id, error=event.error)

    @staticmethod
    def _tool_usage_will_retry(source: Any, event: "ToolUsageErrorEvent") -> bool:
        # When a tool raises, ToolUsage (used by the ReAct text tool path) emits ToolUsageErrorEvent, then
        # increments _run_attempts and calls use() again with the same tool call while _run_attempts is at most
        # _max_parsing_attempts. Every attempt emits its own started and error events, but the LLM asked for (and
        # receives the result of) only one tool call. The error event's run_attempts is the failed attempt's number.
        from crewai.tools.tool_usage import ToolUsage  # pylint: disable=import-outside-toplevel

        if not isinstance(source, ToolUsage):
            return False
        run_attempts = getattr(event, "run_attempts", None)
        max_attempts = getattr(source, "_max_parsing_attempts", None)
        return isinstance(run_attempts, int) and isinstance(max_attempts, int) and run_attempts < max_attempts

    def _on_llm_start(self, source: "BaseLLM", event: "LLMCallStartedEvent") -> None:
        attributes: Dict[str, Any] = {
            GEN_AI_OPERATION_NAME: GenAiOperationNameValues.CHAT.value,
        }

        provider, model_name = self._extract_provider_and_model(source)
        if provider:
            attributes[GEN_AI_PROVIDER_NAME] = provider
        if model_name:
            attributes[GEN_AI_REQUEST_MODEL] = model_name
        self._set_llm_request_span_attributes(attributes, source, event)

        span_name = (
            f"{GenAiOperationNameValues.CHAT.value} {model_name}" if model_name else GenAiOperationNameValues.CHAT.value
        )

        usage = source.get_token_usage_summary()

        messages = event.messages
        if messages:
            if isinstance(messages, str):
                messages = [{"role": "user", "content": messages}]
            system_instructions = [m for m in messages if m.get("role") == "system"]
            non_system_messages = [m for m in messages if m.get("role") != "system"]
            if system_instructions:
                parts = [p for m in system_instructions for p in content_to_parts(m.get("content", ""))]
                attributes[GEN_AI_SYSTEM_INSTRUCTIONS] = serialize_to_json_string(parts)
            if non_system_messages:
                attributes[GEN_AI_INPUT_MESSAGES] = serialize_to_json_string(
                    [self._to_input_message(m) for m in non_system_messages]
                )

        parent_event_id = self._get_parent_event_id(event)
        if tool_defs := self._llm_call_tool_definitions(event):
            attributes[GEN_AI_TOOL_DEFINITIONS] = serialize_to_json_string(tool_defs, max_depth=sys.maxsize)

        self._start_span(
            span_name,
            event.event_id,
            attributes,
            parent_event_id,
            kind=SpanKind.CLIENT,
            initial_token_usage=(usage.prompt_tokens, usage.completion_tokens),
        )
        self._task_or_agent_id_to_started_llm_event_id.put(self._get_task_or_agent_id(event), event.event_id)

    def _on_llm_completed(  # pylint: disable=too-many-locals,too-many-branches
        self, source: "BaseLLM", event: "LLMCallCompletedEvent"
    ) -> None:
        attrs: Dict[str, Any] = {}

        from crewai.events.types.llm_events import LLMCallType  # pylint: disable=import-outside-toplevel

        finish_reason = getattr(event, "finish_reason", None) or (
            "tool_call" if event.call_type == LLMCallType.TOOL_CALL else "stop"
        )
        attrs[GEN_AI_RESPONSE_FINISH_REASONS] = [finish_reason]
        if response_id := getattr(event, "response_id", None):
            attrs[GEN_AI_RESPONSE_ID] = response_id

        response = event.response
        if response:
            if isinstance(response, str):
                attrs[GEN_AI_OUTPUT_MESSAGES] = serialize_to_json_string(
                    [self._to_output_message({"role": "assistant", "content": response}, finish_reason)]
                )
            elif isinstance(response, list) and response:
                if isinstance(response[0], dict) and "role" in response[0]:
                    attrs[GEN_AI_OUTPUT_MESSAGES] = serialize_to_json_string(
                        [self._to_output_message(m, finish_reason) for m in response]
                    )
                else:
                    parts = self._to_tool_call_parts(response)
                    if parts:
                        attrs[GEN_AI_OUTPUT_MESSAGES] = serialize_to_json_string(
                            [{"role": "assistant", "parts": parts, "finish_reason": finish_reason}]
                        )

        _, model_name = self._extract_provider_and_model(source)
        if model_name:
            attrs[GEN_AI_RESPONSE_MODEL] = model_name

        started_event_id = first_not_none(
            self._task_or_agent_id_to_started_llm_event_id.pop(self._get_task_or_agent_id(event)),
            event.started_event_id,
        )

        # crewai >=1.13.0 reports per-call usage on the completed event; older versions only expose a
        # cumulative summary, so diff it against the snapshot taken when the call started.
        span_entry = self._event_id_to_span.get(started_event_id)
        prev_prompt_tokens, prev_completion_tokens = span_entry.initial_token_usage if span_entry else (0, 0)
        event_usage = getattr(event, "usage", None)
        cache_read_input_tokens = 0
        cache_creation_input_tokens = 0
        reasoning_output_tokens = 0
        if isinstance(event_usage, dict):
            input_tokens = (
                event_usage.get("prompt_tokens")
                or event_usage.get("inputTokens")
                or event_usage.get("input_tokens")
                or 0
            )
            output_tokens = (
                event_usage.get("completion_tokens")
                or event_usage.get("outputTokens")
                or event_usage.get("output_tokens")
                or 0
            )
            cache_read_input_tokens = event_usage.get("cached_prompt_tokens") or 0
            cache_creation_input_tokens = event_usage.get("cache_creation_tokens") or 0
            reasoning_output_tokens = event_usage.get("reasoning_tokens") or 0
        else:
            usage: "UsageMetrics" = source.get_token_usage_summary()
            input_tokens = usage.prompt_tokens - prev_prompt_tokens
            output_tokens = usage.completion_tokens - prev_completion_tokens
        if input_tokens > 0:
            attrs[GEN_AI_USAGE_INPUT_TOKENS] = input_tokens
        if output_tokens > 0:
            attrs[GEN_AI_USAGE_OUTPUT_TOKENS] = output_tokens
        if cache_read_input_tokens > 0:
            attrs[GEN_AI_USAGE_CACHE_READ_INPUT_TOKENS] = cache_read_input_tokens
        if cache_creation_input_tokens > 0:
            attrs[GEN_AI_USAGE_CACHE_CREATION_INPUT_TOKENS] = cache_creation_input_tokens
        if reasoning_output_tokens > 0:
            attrs[GEN_AI_USAGE_REASONING_OUTPUT_TOKENS] = reasoning_output_tokens

        self._end_span(started_event_id, attrs)

    def _on_llm_failed(self, source: Any, event: "LLMCallFailedEvent") -> None:
        started_event_id = first_not_none(
            self._task_or_agent_id_to_started_llm_event_id.pop(self._get_task_or_agent_id(event)),
            event.started_event_id,
        )
        self._end_span(started_event_id, error=getattr(event, "error", None))

    def _maybe_end_pending_llm_span_for_tool_call(self, source: Any, event: "ToolUsageStartedEvent") -> None:
        # Some CrewAI tool-call paths transition directly to ToolUsageStartedEvent
        # without a matching LLMCallCompletedEvent. Finalize the pending LLM span
        # with the tool call and token usage before the tool span starts.
        agent = first_not_none(getattr(source, "agent", None), self._get_event_agent(event))
        llm = source if hasattr(source, "get_token_usage_summary") else getattr(agent, "llm", None)
        if not llm:
            return
        started_event_id = self._task_or_agent_id_to_started_llm_event_id.pop(self._get_task_or_agent_id(event))
        if not started_event_id:
            return

        parts = []
        for message in reversed(getattr(source, "messages", None) or []):
            if isinstance(message, dict) and message.get("role") == "assistant":
                parts = self._to_tool_call_parts(message.get("tool_calls") or [])
                if parts:
                    break
        if not parts:
            parts = self._to_tool_call_parts([{"name": event.tool_name, "input": event.tool_args}])

        attrs: Dict[str, Any] = {
            GEN_AI_RESPONSE_FINISH_REASONS: ["tool_call"],
            GEN_AI_OUTPUT_MESSAGES: serialize_to_json_string(
                [{"role": "assistant", "parts": parts, "finish_reason": "tool_call"}]
            ),
        }
        _, model_name = self._extract_provider_and_model(llm)
        if model_name:
            attrs[GEN_AI_RESPONSE_MODEL] = model_name

        span_entry = self._event_id_to_span.get(started_event_id)
        previous = span_entry.initial_token_usage if span_entry else (0, 0)
        usage: "UsageMetrics" = llm.get_token_usage_summary()
        if (input_tokens := usage.prompt_tokens - previous[0]) > 0:
            attrs[GEN_AI_USAGE_INPUT_TOKENS] = input_tokens
        if (output_tokens := usage.completion_tokens - previous[1]) > 0:
            attrs[GEN_AI_USAGE_OUTPUT_TOKENS] = output_tokens

        self._end_span(started_event_id, attrs)

    def _get_parent_event_id(self, event: Any) -> Optional[str]:
        parent_event_id = getattr(event, "parent_event_id", None)
        if parent_event_id and self._event_id_to_span.get(parent_event_id):
            return parent_event_id
        task_or_agent_id = self._get_task_or_agent_id(event)
        return (
            task_or_agent_id if task_or_agent_id and self._event_id_to_span.get(task_or_agent_id) else parent_event_id
        )

    @staticmethod
    def _get_task_or_agent_id(event: Any) -> str:
        task_id = first_not_none(
            getattr(getattr(event, "task", None), "id", None),
            getattr(event, "task_id", None),
        )
        agent_id = first_not_none(
            getattr(getattr(event, "agent", None), "id", None),
            getattr(event, "agent_id", None),
        )
        return str(first_not_none(task_id, agent_id, ""))

    @staticmethod
    def _get_event_agent(event: Any) -> Any:
        return first_not_none(
            getattr(event, "from_agent", None),
            getattr(event, "agent", None),
            getattr(event, "agent_id", None),
        )

    def _start_span(
        self,
        name: str,
        event_id: str,
        attributes: Optional[Dict[str, Any]] = None,
        parent_event_id: Optional[str] = None,
        kind: SpanKind = SpanKind.INTERNAL,
        *,
        root_event_id: Optional[str] = None,
        initial_token_usage: Tuple[int, int] = (0, 0),
    ) -> None:
        parent_entry = self._event_id_to_span.get(parent_event_id) if parent_event_id else None
        if parent_entry:
            # continue the trace under the parent span recorded for this CrewAI event
            parent_ctx = trace.set_span_in_context(parent_entry.span)
        elif root_event_id is not None or parent_event_id is None:
            # a CrewAI root may run inside an incoming request trace, preserving that
            # caller context when CrewAI does not provide a parent span to continue
            parent_ctx = context.get_current()
        else:
            # the parent ID is missing from our span map, so do not
            # use the active context because it may belong to another concurrent crew
            parent_ctx = context.Context()

        if root_event_id is None:
            if parent_entry:
                root_event_id = parent_entry.root_event_id
            else:
                # If the parent has already been cleaned up, keep this orphan in its own cleanup scope.
                root_event_id = event_id
        span = self._tracer.start_span(name, kind=kind, attributes=attributes, context=parent_ctx)
        token = context.attach(trace.set_span_in_context(span))
        self._event_id_to_span.put(
            event_id,
            _SpanEntry(
                span=span,
                token=token,
                root_event_id=root_event_id,
                initial_token_usage=initial_token_usage,
            ),
        )

    def _end_span(
        self,
        started_event_id: Optional[str],
        set_attrs: Optional[Dict[str, Any]] = None,
        error: Optional[Any] = None,
    ) -> None:
        if not started_event_id:
            return
        entry = self._event_id_to_span.pop(started_event_id)
        if entry:
            if set_attrs:
                for key, value in set_attrs.items():
                    if value is not None:
                        entry.span.set_attribute(key, value)
            if error:
                entry.span.set_status(Status(StatusCode.ERROR, str(error)))
                entry.span.set_attribute(ERROR_TYPE, self._get_error_type(error))
            else:
                entry.span.set_status(Status(StatusCode.OK))
            entry.span.end()
            try_detach(entry.token)

    def _end_spans_for_root_event(self, root_event_id: Optional[str], error: Optional[Any] = None) -> None:
        if not root_event_id:
            return
        error_type = self._get_error_type(error) if error else None

        removed_span_entries = self._event_id_to_span.pop_items_if_matches(
            lambda _, span_entry: span_entry.root_event_id == root_event_id
        )
        removed_event_ids = {event_id for event_id, _entry in removed_span_entries}
        self._task_or_agent_id_to_started_llm_event_id.pop_items_if_matches(
            lambda _, event_id: event_id in removed_event_ids
        )
        self._retrying_tool_usage_id_to_started_event_id.pop_items_if_matches(
            lambda _, pending: pending[1] in removed_event_ids
        )
        for _, entry in reversed(removed_span_entries):
            if entry.span.is_recording():
                if error:
                    entry.span.set_status(Status(StatusCode.ERROR, str(error)))
                    entry.span.set_attribute(ERROR_TYPE, error_type)
                else:
                    entry.span.set_status(Status(StatusCode.OK))
                entry.span.end()
                try_detach(entry.token)

    @staticmethod
    def _get_error_type(error: Any) -> str:
        # error.type must be a low-cardinality class name, not the message (which can contain task or tool content).
        # Most CrewAI failure events carry the error as a string, but this handler runs synchronously inside
        # CrewAI's except block, so the exception being handled gives the real type.
        if isinstance(error, BaseException):
            return type(error).__qualname__
        active_exception = sys.exc_info()[1]
        return type(active_exception).__qualname__ if active_exception else ErrorTypeValues.OTHER.value

    @staticmethod
    def _extract_provider_and_model(llm: Any) -> Tuple[Optional[str], Optional[str]]:
        if not llm:
            return None, None
        model = getattr(llm, "model", None)
        if not model:
            return None, None
        if "/" in model:
            prefix, _, model_part = model.partition("/")
            provider_name = PROVIDER_MAP.get(prefix.lower(), prefix)
            return provider_name, model_part
        provider = getattr(llm, "provider", None)
        if provider:
            return PROVIDER_MAP.get(provider.lower(), provider), model
        return None, model

    @staticmethod
    def _to_input_message(msg: Dict[str, Any]) -> Dict[str, Any]:
        role = msg.get("role", "user")
        if role == "tool":
            part: Dict[str, Any] = {"type": "tool_call_response"}
            if msg.get("tool_call_id"):
                part["id"] = msg["tool_call_id"]
            part["response"] = msg.get("content", "")
            return {"role": role, "parts": [part]}
        parts = []
        content = msg.get("content")
        if content:
            parts.extend(content_to_parts(content))
        tool_calls = msg.get("tool_calls")
        if tool_calls:
            parts.extend(OpenTelemetryEventHandler._to_tool_call_parts(tool_calls))
        if not parts:
            parts.append({"type": "text", "content": ""})
        return {"role": role, "parts": parts}

    @staticmethod
    def _to_output_message(msg: Dict[str, Any], finish_reason: str = "stop") -> Dict[str, Any]:
        parts = []
        content = msg.get("content")
        if content:
            parts.extend(content_to_parts(content))
        tool_calls = msg.get("tool_calls")
        if tool_calls:
            parts.extend(OpenTelemetryEventHandler._to_tool_call_parts(tool_calls))
        if not parts:
            parts.append({"type": "text", "content": ""})
        return {
            "role": msg.get("role", "assistant"),
            "parts": parts,
            "finish_reason": finish_reason,
        }

    @staticmethod
    def _set_llm_request_span_attributes(
        attributes: Dict[str, Any],
        llm: "BaseLLM",
        event: Optional["LLMCallStartedEvent"] = None,
    ) -> None:
        additional_params = getattr(llm, "additional_params", None) or {}
        additional_model_request_fields = getattr(llm, "additional_model_request_fields", None) or {}
        stop = first_not_none(
            getattr(event, "stop_sequences", None),
            getattr(event, "stop", None),
            getattr(llm, "stop_sequences", None),
            getattr(llm, "stop", None),
            additional_params.get("stop_sequences"),
            additional_params.get("stop"),
            additional_model_request_fields.get("stop_sequences"),
            additional_model_request_fields.get("stop"),
        )
        request_attributes = {
            GEN_AI_REQUEST_TEMPERATURE: first_not_none(
                getattr(event, "temperature", None),
                getattr(llm, "temperature", None),
                additional_params.get("temperature"),
                additional_model_request_fields.get("temperature"),
            ),
            GEN_AI_REQUEST_TOP_P: first_not_none(
                getattr(event, "top_p", None),
                getattr(llm, "top_p", None),
                additional_params.get("top_p"),
                additional_model_request_fields.get("top_p"),
            ),
            GEN_AI_REQUEST_TOP_K: first_not_none(
                getattr(event, "top_k", None),
                getattr(llm, "top_k", None),
                additional_params.get("top_k"),
                additional_model_request_fields.get("top_k"),
            ),
            GEN_AI_REQUEST_MAX_TOKENS: first_not_none(
                getattr(event, "max_tokens", None),
                getattr(event, "max_output_tokens", None),
                getattr(event, "max_completion_tokens", None),
                getattr(llm, "max_tokens", None),
                getattr(llm, "max_output_tokens", None),
                getattr(llm, "max_completion_tokens", None),
                additional_params.get("max_tokens"),
                additional_params.get("max_output_tokens"),
                additional_params.get("max_completion_tokens"),
                additional_model_request_fields.get("max_tokens"),
                additional_model_request_fields.get("max_output_tokens"),
                additional_model_request_fields.get("max_completion_tokens"),
            ),
            GEN_AI_REQUEST_FREQUENCY_PENALTY: first_not_none(
                getattr(event, "frequency_penalty", None),
                getattr(llm, "frequency_penalty", None),
                additional_params.get("frequency_penalty"),
                additional_model_request_fields.get("frequency_penalty"),
            ),
            GEN_AI_REQUEST_PRESENCE_PENALTY: first_not_none(
                getattr(event, "presence_penalty", None),
                getattr(llm, "presence_penalty", None),
                additional_params.get("presence_penalty"),
                additional_model_request_fields.get("presence_penalty"),
            ),
            GEN_AI_REQUEST_SEED: first_not_none(
                getattr(event, "seed", None),
                getattr(llm, "seed", None),
                additional_params.get("seed"),
                additional_model_request_fields.get("seed"),
            ),
            GEN_AI_REQUEST_CHOICE_COUNT: first_not_none(
                getattr(event, "choice_count", None),
                getattr(event, "n", None),
                getattr(llm, "choice_count", None),
                getattr(llm, "n", None),
                additional_params.get("choice_count"),
                additional_params.get("n"),
                additional_model_request_fields.get("choice_count"),
                additional_model_request_fields.get("n"),
            ),
            GEN_AI_REQUEST_STREAM: first_not_none(
                getattr(event, "stream", None),
                getattr(llm, "stream", None),
                additional_params.get("stream"),
                additional_model_request_fields.get("stream"),
            ),
            GEN_AI_REQUEST_STOP_SEQUENCES: ([stop] if isinstance(stop, str) else stop) or None,
        }
        attributes.update({attribute: value for attribute, value in request_attributes.items() if value is not None})

    @staticmethod
    def _to_tool_call_parts(tool_calls: list) -> list:
        parts = []
        for tc in tool_calls:
            part: Dict[str, Any] = {"type": "tool_call"}
            if isinstance(tc, dict):
                function = tc.get("function") or {}
                if name := tc.get("name") or function.get("name"):
                    part["name"] = name
                if arguments := tc.get("input") or tc.get("arguments") or function.get("arguments"):
                    part["arguments"] = arguments
                tc_id = tc.get("toolUseId") or tc.get("id")
                if tc_id:
                    part["id"] = tc_id
            elif hasattr(tc, "function"):
                func = tc.function
                if getattr(func, "name", None):
                    part["name"] = func.name
                if getattr(func, "arguments", None):
                    part["arguments"] = func.arguments
                if getattr(tc, "id", None):
                    part["id"] = tc.id
            else:
                continue
            parts.append(part)
        return parts

    @staticmethod
    def _find_tool_description(source: Any, event: Any, tool_name: Optional[str]) -> Optional[str]:
        if not tool_name:
            return None
        tool_class = getattr(event, "tool_class", None)
        if tool_class:
            desc = getattr(tool_class, "description", None)
            if desc:
                return OpenTelemetryEventHandler._normalize_tool_description(desc)
        for tools_holder in [source, getattr(source, "agent", None), getattr(event, "agent", None)]:
            tools = getattr(tools_holder, "tools", None) if tools_holder else None
            if not tools:
                continue
            for tool in tools:
                if getattr(tool, "name", None) == tool_name:
                    desc = getattr(tool, "description", None)
                    if desc:
                        return OpenTelemetryEventHandler._normalize_tool_description(desc)
        return None

    def _llm_call_tool_definitions(self, event: "LLMCallStartedEvent") -> list:
        # The tools sent on this call, in OpenAI function format. When BaseLLM._emit_call_started_event built this
        # event, _EmitCallStartedEventWrapper kept its tools argument: event.tools is only a serialized copy of it.
        call_id, tools = _llm_call_tools.get() or (None, None)
        with_parameters = True
        if call_id is None or call_id != getattr(event, "call_id", None):
            # Some other code built this event. In CrewAI 1.10.0 to 1.15.50 that is only LLM.call and LLM.acall before
            # 1.14.7, which set event.tools to the tools themselves. But if the wrapper isn't installed, this event may
            # come from _emit_call_started_event after all, so leave out parameters rather than guess.
            tools = getattr(event, "tools", None)
            with_parameters = self.keeps_llm_call_tools
        tool_defs = []
        for tool in tools or []:
            function = get_value(tool, "function") or {}
            if not (name := get_value(function, "name")):
                continue
            tool_def: Dict[str, Any] = {"type": "function", "name": name}
            if description := get_value(function, "description"):
                tool_def["description"] = description
            parameters = OpenTelemetryEventHandler._normalize_tool_parameters(get_value(function, "parameters"))
            if with_parameters and parameters is not None:
                tool_def["parameters"] = parameters
            tool_defs.append(tool_def)
        return tool_defs

    @staticmethod
    def _extract_tool_definitions(tools: Any) -> list:
        defs = []
        used_names = set()
        for tool in tools:
            tool_def: Dict[str, Any] = {"type": "function"}
            if name := getattr(tool, "name", None):
                tool_def["name"] = OpenTelemetryEventHandler._normalize_tool_name(name, used_names)
            description = OpenTelemetryEventHandler._normalize_tool_description(getattr(tool, "description", None))
            if description:
                tool_def["description"] = description
            parameters = OpenTelemetryEventHandler._normalize_tool_parameters(getattr(tool, "args_schema", None))
            if parameters is not None:
                tool_def["parameters"] = parameters
            defs.append(tool_def)
        return defs

    @staticmethod
    def _normalize_tool_parameters(parameters: Any) -> Optional[Dict[str, Any]]:
        # A tool's parameters as a JSON schema, from its Pydantic args_schema or a schema dictionary
        if isinstance(parameters, type) and hasattr(parameters, "model_json_schema"):
            try:
                return parameters.model_json_schema()
            except Exception:  # pylint: disable=broad-exception-caught
                return None
        return parameters if isinstance(parameters, dict) else None

    @staticmethod
    def _normalize_tool_name(name: str, used_names: Optional[set[str]] = None) -> str:
        # The name CrewAI sends the model for a tool, as crewai.utilities.string_utils.sanitize_tool_name (1.10.1+)
        # makes it, so crew and agent spans name tools as chat and execute_tool spans do
        # Reference from CrewAI main:
        # https://github.com/crewAIInc/crewAI/blob/96c4d85b6423dd06b7f1c38f12dd472399c6ce43/lib/crewai/src/crewai/utilities/string_utils.py#L26-L60
        name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
        name = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)  # HTTPRequestTool -> HTTP_RequestTool
        name = re.sub(r"([a-z])([A-Z])", r"\1_\2", name)  # HTTP_RequestTool -> HTTP_Request_Tool
        name = re.sub(r"['\"]+", "", name.lower())
        name = re.sub(r"[^a-z0-9]+", "_", name).strip("_")
        if name[:1].isdigit():
            name = f"_{name}"
        if len(name) > 64:  # the tool name limit of OpenAI and Bedrock: CrewAI ends a longer name with its hash
            suffix = "_" + hashlib.sha256(name.encode()).hexdigest()[:8]
            name = name[: 64 - len(suffix)].rstrip("_") + suffix
        # CrewAI's duplicate-name handling:
        # https://github.com/crewAIInc/crewAI/blob/96c4d85b6423dd06b7f1c38f12dd472399c6ce43/lib/crewai/src/crewai/utilities/agent_utils.py#L292-L300
        if used_names is not None:
            base_name = name
            counter = 2
            while name in used_names:
                name = OpenTelemetryEventHandler._normalize_tool_name(f"{base_name}_{counter}")
                counter += 1
            used_names.add(name)
        return name

    @staticmethod
    def _normalize_tool_description(desc: Optional[str]) -> Optional[str]:
        # crewai <1.15.3 stored the LLM prompt composite in description; strip it to the authored text.
        # See crewai 1.15.3 changelog: https://github.com/crewAIInc/crewAI/releases/tag/1.15.3
        if not desc:
            return desc
        match = re.match(r"^Tool Name:.*\nTool Arguments:.*\nTool Description:\s*", desc, re.DOTALL)
        return desc[match.end() :] if match else desc
