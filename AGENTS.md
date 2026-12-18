# Agent Guidelines

Guidance for AI coding agents working in this repository.

## Testing

Write **a few system-level ("pseudo-e2e") tests, not many unit tests.** Run the real system from the entry point a
user would call, then make precise assertions on the telemetry your change affects. One test that drives a real
flow covers every code path along the way. A test that only shows a helper returns the right value does not cover
the change.

### How many tests

- **One scenario test per user flow, not one per branch.** Exercise every path the change touches inside that
  flow. Fold provider/format variants and the off path (env flag disabled, unsupported version, optional dependency
  missing, inputs the fix must leave alone) into the same test with `subTest`, unless one needs different setup.
- **Extend before you add.** If an existing test already drives the flow, add your assertions to it. Add a new test
  only for a user flow that no existing test covers.
- **Expect 1-3 new tests per PR.** If you have more, consolidate them before you open the PR.

### How to write them

- **Drive the public entry point:** `crew.kickoff()`, `agent.kickoff()`, `chain.invoke()`, `graph.invoke()`, an MCP
  client call, a request to an instrumented app. Never call the function you changed directly. That includes
  private methods (`_format_*`, `_on_*`, `_end_span`, ...) and instrumentation classes such as
  `OpenTelemetryCallbackHandler` or `OpenTelemetryEventHandler`.
- **Use the real OTel pipeline:** a real `TracerProvider`, real span processors and an `InMemorySpanExporter`, with
  the instrumentor enabled through `instrument(tracer_provider=...)`. For distro configuration changes, go through
  the distro configurator.
- **Mock only at the process boundary:** the provider's HTTP transport (`call_mock_llm` in
  `tests/.../instrumentation/conftest.py`, `httpx.MockTransport`), AWS endpoints, and time. A fake model that
  subclasses the framework's own base class (e.g. `FakeChatModel` over `GenericFakeChatModel`) also counts. Never
  mock or patch ADOT code or the framework's internals, and never build framework events by hand when a real run
  would emit them.
- **Shape mock responses like the real provider's:** tool-call blocks, `call_id` vs `id`, streaming chunks, error
  responses.
- **Assert exactly.** Find the span(s) by name and assert exact attribute values, status, and parent/child links.
  Parse JSON attributes (`gen_ai.input.messages`, `gen_ai.output.messages`) and compare the full structure. Check that
  the surrounding span tree did not regress (`_assert_trace_spans`, `_assert_span_parent`, `_assert_spans_all_ended`).
  Do not use `len(spans) > 0`, a bare `assertIsNotNone`, a substring `assertIn` when the exact value is known,
  `assert_called_once_with` in place of telemetry assertions, or the implementation's own helpers to compute the
  expected value.
- **Reuse the existing harness:** the test class for the instrumentation and its helpers (`_kickoff_failing_crew`,
  `_mock_response`, `_mock_tool_call`, `_find_span`, `call_mock_llm`, ...). Do not build parallel fixtures or a new
  tracer setup.

Pure logic with many input combinations (ARN/URL parsers, attribute mappers, sampling rules) may get one extra
table-driven test with `subTest` on top of the system-level test. Write one table, not one test per case.

### Property and differential tests (only when requested)

Write these only when the issue, the PR reviewer, or the user asks for them. They add to the system-level test; they
do not replace it.

**Property tests** state a rule that must hold for every input and let a library search for a counterexample. Use them
for pure logic where a hand-picked table would miss edge cases.

- Use [Hypothesis](https://hypothesis.readthedocs.io/). If it is not installed yet, add `test: hypothesis` to `deps`
  under `[testenv]` in `tox.ini` and pin it in `dev-requirements.txt` (which the test envs use only as constraints),
  then say so in the PR description.
- Pick a real property, not a restatement of the implementation:
  - **Round-trip:** parse then format (or serialize then parse) gives back the input, e.g. ARN/URL parsing, the JSON
    in `gen_ai.input.messages` / `gen_ai.output.messages`.
  - **Invariant:** something that can never happen, e.g. a truncated attribute never exceeds its limit, a sampling
    decision depends only on its inputs.
  - **Idempotency:** doing it twice equals doing it once, e.g. calling `instrument()` twice emits no duplicate spans.
- Write one property test per property, not one per input shape. Keep example counts at the default so the suite stays
  fast, and do not add `@example` cases to force a pass.

**Differential tests** treat the old behavior as the oracle. Use them for refactors and migrations that should not
change output, or that change it in a known way.

- Run the same scenarios on the base branch and on your branch, and capture the finished spans from each:
  name, kind, status, attributes, and parent links.
- Normalize what is expected to differ (span/trace IDs, timestamps, durations), then diff the two outputs.
- Any remaining difference is a bug unless it appears on an **approved-changes list** in the PR description (e.g.
  "`gen_ai.system` renamed to `gen_ai.provider.name`"). Add to the list only for changes the issue or reviewer asked
  for.
- Report the result in the PR description: which scenarios were compared and which differences remained. The capture
  script is a verification step. Do not commit it unless asked.

### Keep the checks honest

- **Prove the test catches the bug.** A bugfix test must fail without the fix and pass with it. Remove the source
  change, run the test and watch it fail, restore the change, and watch it pass. For an uncommitted fix:
  `git stash push --include-untracked -- aws-opentelemetry-distro/src`, run, `git stash pop`, run. For a committed
  fix, reverse-apply its diff instead.
- **Do not weaken existing tests to make them pass.** Do not delete, loosen, or rewrite an existing assertion, and do
  not skip or xfail a test, unless the change intentionally alters that behavior. If you do, say which assertion
  changed and why in the PR description.
- **No sleeps, retries, or reruns to get a flaky test green.** Find the root cause. If you can't, stop and ask.
- **Stop after three failed fix attempts.** If a test still fails after three rounds, stop and explain what you
  tried instead of continuing to change code or tests.
- **Say how you verified it.** In the PR description, list the tox envs you ran (including `-oldest` if relevant),
  whether you checked fail-before, and whether you ran contract tests.

### Reference tests

All paths are relative to `aws-opentelemetry-distro/tests/amazon/opentelemetry/distro/instrumentation/`.

- `crewai/test_crewai_instrumentor.py::test_error_type_for_tool_error`: a real crew kickoff with a mocked LLM and a
  tool that raises, asserting the exact `error.type` on the tool span.
- `crewai/test_crewai_instrumentor.py::test_lite_agent_kickoff`: the full span tree from `Agent.kickoff()`.
- `langchain/test_langchain_instrumentor.py::test_chat_model_records_input_and_output_messages`: a chat model
  invoked through LangChain, with the message attributes asserted on the resulting span.

### Running tests

Tests run through tox. Each run reinstalls the distro from `aws-opentelemetry-distro/` (not an editable install), so
source changes, including a fail-before stash, take effect on the next run.

```bash
# Core distro tests (excludes GenAI instrumentations)
tox -e 3.12-test-aws-opentelemetry-distro

# A GenAI instrumentation suite: langchain, crewai, llama-index, mcp, openai-agents
tox -e 3.12-test-aws-opentelemetry-distro-crewai-latest

# A single test
tox -e 3.12-test-aws-opentelemetry-distro-crewai-latest -- -k test_error_type_for_tool_error
```

With the `tox-uv` plugin (shown by `tox --version`), add `--override testenv.uv_seed=true`. Otherwise `commands_pre`
fails with `No module named pip`.

Also run the `-oldest` variant when the change depends on framework behavior that may differ across supported
versions. CrewAI supports Python 3.10-3.13. The other suites support 3.10-3.14.

**Contract tests** are the true end-to-end layer: a sample app under `contract-tests/images/applications/` is
auto-instrumented and sends telemetry to a mock collector. Run them (see `contract-tests/README.md`; requires Docker)
when a change affects Application Signals attributes, HTTP/AWS SDK/database instrumentation, or distro
configuration. To build only the relevant image: `./scripts/set-up-contract-tests.sh "" <app>`.
