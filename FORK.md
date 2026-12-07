# Fork: `b2os-core`

This branch is the core of B2OS (a personal agent OS) on Temporal's Claude Agent SDK integration,
`python/claude_agent_sdk`. It tracks the integration's rewrite, [temporalio/ai-integrations#759], and
carries only changes that no extension point reaches. Every change has a way back upstream and a
condition for dropping it. When Temporal releases the integration, each row is checked against the
release, and the branch shrinks toward Temporal's own package.

The package and import names are upstream's (`temporalio-claude-agent-sdk`, `temporalio.claude_agent_sdk`),
so a change here applies upstream as it is. Use it through a git source, never next to Temporal's package:

```toml
[tool.uv.sources]
temporalio-claude-agent-sdk = { git = "https://github.com/barmoshe/ai-integrations", subdirectory = "python/claude_agent_sdk", branch = "b2os-core" }
```

Base: #759's head `fc7b677` (2026-12-08), merged in over the earlier base `de12d5e`. It answers its
review so far: the client reconnects only after a transient failure (a cancelled Activity, or one that
failed as non-retryable, reaches the caller; `_should_raise` now lives in `_transport.py` and reads the
Activity's retry state), `async with TemporalClaudeSDKClient(...)` keeps its type, a turn's query context
is cleared when it finishes, a missing CLI fails the connect Activity at once, and a failed `connect()`
disconnects. Recovery on another host is documented in temporalio/documentation#5892 (share the
transcripts, or restore one in a `before_connect` hook).

Open on that base, from Temporal's review bot on `fc7b677` and left to upstream: a Workflow class with
`__slots__` cannot connect (the transport stores its UUID generator on the Workflow object), an explicit
`connect()` without a prompt can resend a prompt abandoned on the previous connection, and a `cwd` missing on
every Worker is retried nine times before it fails.

## Changes

| Change | Why | Upstream | Drop when |
|---|---|---|---|
| `claude-agent-sdk>=0.2.163,<0.3` (lock 0.2.187) | Apps on a newer SDK can't adopt the integration; the three private SDK parts it uses still exist in 0.2.190 | issue #767, PR #770 | #770 or an equal range is released |
| `TemporalTransport` rejects `options.session_store` | The SDK would call the store's `append()` from Workflow code, where replay repeats it, and loads a stored session only for its own transport | #770 review (P2); fix on #770 | upstream rejects or supports it |
| `options.client_app` reaches Claude Code as `CLAUDE_AGENT_SDK_CLIENT_APP`, over `options.env` | `_connect_input()` dropped it, so the CLI got no identifier or a conflicting one | #770 review (P3); fix on #770 | upstream carries it |
| Claude Code exiting with a code from 1 to 127 fails the read Activity with a non-retryable `ProcessError`; a signal stays retryable | Such a code is Claude Code's own failure (a flag it rejects, a session it can't resume), so with upstream's rule the client stops instead of restarting it (upstream stops only on a CLI that is missing at connect). A crash or a kill (a negative code, or 128 plus the signal when Claude Code catches it, 143 for SIGTERM) still repeats the turn | follow-up to #759's review (Brian Strauch, P1) | upstream classifies Claude Code's exits |
| `TemporalClaudeSDKClient` reconnects at most 3 times within a turn | Upstream reconnects after any retryable failure, so one that keeps coming back (a sandbox answering 503 to every prompt) resends the prompt forever; the cap lets it reach the caller | follow-up to #759's review | upstream bounds reconnects |
| `test_an_mcp_server_turned_off_stays_off_after_losing_claude_code` runs with `ENABLE_TOOL_SEARCH=false` | Claude Code 2.1.330 defers MCP tools behind tool search, so they're missing from every request's tool list; the test checks that list | to raise with the range (#767, #770) | upstream's tests run on a Claude Code with tool search |
| The SIGTERM case of `test_losing_claude_code_during_a_model_call_repeats_the_turn` accepts a turn that isn't repeated | Claude Code 2.1.330 (bundled with 0.2.187) finishes the model call in flight when terminated, so the turn ends with its answer after one request; 2.1.301 exits at once. On 0.2.187 the test failed every time it ran alone | to raise with the range (#767, #770) | upstream's tests run on a Claude Code that does this |

Dropped after upstream's `18410c5`: our own reconnect rule and `__aenter__` (upstream's are equal), and a
transcript check in the default connector (upstream documents cross-host recovery instead; a check like it
belongs in a connector of the app's own).

## Not in the fork yet

From the B2OS trials (`bar_builds` ADR 1115):

- A finished tool call is not run again when a turn is redone (issue #769).
- No claude.ai connectors by default (issue #766): pass `extra_args={"strict-mcp-config": None}` meanwhile.
- Stream events kept out of the Workflow's history when a connection hook publishes them (a streamed turn is about
  160 history events against 43 unstreamed).
- A chat that waits on `all_handlers_finished()` with a stream subscriber attached must call
  `WorkflowStream.detach_pollers()` first (issue #768); a pattern for the app, not the library.

[temporalio/ai-integrations#759]: https://github.com/temporalio/ai-integrations/pull/759
