# Agent Guidelines

Guidance for AI coding agents working in this repository.

## Testing

Default to **system-level ("pseudo-e2e") tests**: run the real system from the entry point a user would call, then
make precise assertions on the telemetry your change affects. A test that only shows a helper function returns
the right value is not enough coverage for a change.

### Do

- **Drive the public entry point.** Invoke the instrumented library the way a user does: `crew.kickoff()`,
  `agent.kickoff()`, `chain.invoke()`, `graph.invoke()`, an MCP client call, a request to an instrumented app.
  Do not call the internal function you changed. This applies to private methods (`_format_*`, `_on_*`,
  `_end_span`, ...) and to instrumentation classes such as `OpenTelemetryCallbackHandler` or `OpenTelemetryEventHandler`.
- **Use the real OTel pipeline.** Use a real `TracerProvider`, real span processors and an `InMemorySpanExporter`,
  with the instrumentor enabled through `instrument(tracer_provider=...)`. If the change touches distro
  configuration, go through the distro configurator.
- **Mock only at the process boundary.** That means the provider's HTTP transport (`call_mock_llm` in
  `tests/.../instrumentation/conftest.py`, `httpx.MockTransport`), AWS endpoints, and time. A fake model
  that subclasses the framework's own model base class also counts (for example, `FakeChatModel`, which subclasses
  `GenericFakeChatModel`). Never mock or patch ADOT code or the instrumented framework's internals.
- **Make precise assertions on the spans your change affects.** Find the exact span(s) by name, then assert the
  exact attribute values, status, and parent/child links. Parse JSON attributes such as `gen_ai.input.messages`
  and `gen_ai.output.messages`, then compare the full structure. Also check that the surrounding span tree did not
  regress, with the expected span names/count and parentage (for example, `_assert_trace_spans`, `_assert_span_parent`,
  `_assert_spans_all_ended`).
- **Feed realistic inputs.** Shape mock responses like the real provider's response for the scenario (tool-call
  blocks, `call_id` vs `id`, streaming chunks, error responses). Cover each provider or format variant the
  change handles, using `subTest` where that reads better.
- **Prove the test catches the bug.** A bugfix test must fail without the fix and pass with it. Verify this:
  `git stash push -- aws-opentelemetry-distro/src`, run the test and watch it fail, then `git stash pop`, run it and
  watch it pass. Say in the PR description that you did this.
- **Cover the off path** for gated behavior: env flag disabled, unsupported framework version, optional
  dependency missing, inputs the fix must leave alone.
- **Extend the existing harness.** Add tests to the existing test class for the instrumentation and reuse its helpers
  (`_kickoff_failing_crew`, `_mock_response`, `_mock_tool_call`, `_find_span`, `call_mock_llm`, ...). Do not
  build parallel fixtures or a new tracer setup.

### Don't

- Make a direct call to a private or internal function the only coverage for a change.
- Assert that a mock was called (`assert_called_once_with`) instead of asserting on the emitted telemetry.
- Use weak assertions such as `len(spans) > 0`, `assertIsNotNone(span)` with nothing after it, or `assertIn` on a
  substring when the exact value is known.
- Compute the expected value with the implementation's own logic or helpers.
- Patch the function under test, or construct framework events by hand when a real run would emit them.

Narrow unit tests are fine **in addition to** a system-level test for pure logic with many input combinations (ARN/URL
parsers, attribute mappers, sampling rules). They do not replace it.

### Reference tests

Use these as models:

- `crewai/test_crewai_instrumentor.py::test_error_type_for_tool_error`: a real crew kickoff with a mocked LLM and a
  tool that raises, asserting the exact `error.type` on the tool span.
- `crewai/test_crewai_instrumentor.py::test_lite_agent_kickoff`: the full span tree from `Agent.kickoff()`.
- `langchain/test_langchain_instrumentor.py::test_chat_model_records_input_and_output_messages`: a chat model
  invoked through LangChain, with the message attributes asserted on the resulting span.

All paths are relative to `aws-opentelemetry-distro/tests/amazon/opentelemetry/distro/instrumentation/`.

### Running tests

Tests run through tox. Each run reinstalls the distro from `aws-opentelemetry-distro/` (not an editable install), so
source changes, including a stash used to check fail-before, take effect on the next tox run.

```bash
# Core distro tests (excludes GenAI instrumentations)
tox -e 3.12-test-aws-opentelemetry-distro

# A GenAI instrumentation suite: langchain, crewai, llama-index, mcp, openai-agents
tox -e 3.12-test-aws-opentelemetry-distro-crewai-latest

# A single test
tox -e 3.12-test-aws-opentelemetry-distro-crewai-latest -- -k test_error_type_for_tool_error
```

If tox has the `tox-uv` plugin (`tox --version` lists it), add `--override testenv.uv_seed=true`. Without it, `uv`
builds envs without pip and `commands_pre` fails with `No module named pip`.

Run the `-oldest` variant too when the change depends on framework behavior that may differ across supported
versions. CrewAI supports Python 3.10-3.13. The other suites support 3.10-3.14.
