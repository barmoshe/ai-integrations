# Fork: `b2os-core`

This branch is the core of B2OS (a personal agent OS) on Temporal's Claude Agent SDK integration,
`python/claude_agent_sdk`. It tracks the integration on `main`, released as `temporalio-claude-agent-sdk`
0.0.4 (2026-12-07, from [temporalio/ai-integrations#759]), and carries only changes that no extension point
reaches. Every change has a way back upstream and a condition for dropping it. When Temporal releases the
integration again, each row is checked against the release, and the branch shrinks toward Temporal's own package.

For B2OS 0.0.2 the fork also carries `python/openai_codex`, with upstream's names
(`temporalio-openai-codex`, `temporalio.openai_codex`).

The Claude package and import names are upstream's (`temporalio-claude-agent-sdk`, `temporalio.claude_agent_sdk`),
so a change here applies upstream as it is. Use it through a git source, never next to Temporal's package:

```toml
[tool.uv.sources]
temporalio-claude-agent-sdk = { git = "https://github.com/barmoshe/ai-integrations", subdirectory = "python/claude_agent_sdk", branch = "b2os-core" }
```

Base: `main` at `5f92074` (#759 squash-merged, released as 0.0.4), with our PR #770 merged in (`e952957`).
What 0.0.4 already does: the client reconnects only after a transient failure (a cancelled Activity, or one that
failed as non-retryable, reaches the caller), `async with TemporalClaudeSDKClient(...)` keeps its type, a turn's
query context is cleared when it finishes, a missing CLI fails the connect Activity at once, and a failed
`connect()` disconnects. Recovery on another host is documented in temporalio/documentation#5892 (share the
transcripts, or restore one in a `before_connect` hook).

Open in 0.0.4, from Temporal's review bot on #759 and left to upstream:

- A Workflow class with `__slots__` cannot connect: the transport stores its UUID generator on the Workflow object.
- An explicit `connect()` without a prompt can resend a prompt abandoned on the previous connection. Fixed in the
  fork by the change below that tracks a turn's prompts: a `connect()` the caller makes starts with none pending.
- A `cwd` missing on every Worker is retried nine times before it fails.
- Resuming a session (`resume` without `resume_session_at`) and losing Claude Code in its first turn sends that
  turn's prompt twice.
- Reading a turn's end with `receive_messages()` and then draining it with `receive_response()` loses the turn's
  checkpoint, so a later reconnect can resume before a turn the caller saw finish.

## Changes

| Change | Why | Upstream | Drop when |
|---|---|---|---|
| `python/openai_codex` accepts `openai-codex>=0.161.0,<0.179.0` (lock 0.178.0) and `tests/helpers/model.py` omits `-c model_supports_reasoning=false` | Upstream's `<0.164.0` excludes 0.178.0, whose bundled CLI rejects the option before the first model request. All 81 tests pass without it on both 0.161.0 and 0.178.0 | to propose the range and fixture change together to Temporal | upstream releases a compatible range and fixture. Remove the SDK and CLI cutoffs on 2026-12-30, once 0.178.0 clears the two-week cooldown |
| `claude-agent-sdk>=0.2.163,<0.3` (lock 0.2.188; 0.2.190, with its `--flag=value` command line, once the two-week cooldown passes on 18/12) | 0.0.4 still requires `<0.2.169`, so apps on a newer SDK can't adopt it; the private SDK parts it uses (`SubprocessCLITransport` with its `_build_command` and `_cli_path`, `types._configure_can_use_tool`, and `Query._send_control_request` for `cancel_queued`) still exist in 0.2.190 | issue #767, PR #770 | #770 or an equal range is released |
| `TemporalTransport` rejects `options.session_store` with a `ValueError` | The SDK would call the store's `append()` from Workflow code, where replay repeats it, and loads a stored session only for its own transport | PR #770 | #770 is released |
| `options.client_app` reaches Claude Code as `CLAUDE_AGENT_SDK_CLIENT_APP`, over `options.env` | `_connect_input()` dropped it, so the CLI got no identifier or a conflicting one | PR #770 | #770 is released |
| Claude Code exiting with a code from 1 to 127 fails the read Activity with a non-retryable `ProcessError`; a signal stays retryable | Such a code is Claude Code's own failure (a flag it rejects, a session it can't resume), so with upstream's rule the client stops instead of restarting it (upstream stops only on a CLI that is missing at connect). A crash or a kill (a negative code, or 128 plus the signal when Claude Code catches it, 143 for SIGTERM) still repeats the turn | follow-up comment on #759 (2026-12-07), no answer yet | upstream classifies Claude Code's exits |
| A turn redone after Claude Code is lost sends again, in order, every prompt no result has taken in, not only the last `query()`; each prompt is written under a uuid of the client's, and a result's `user_message_uuids` says which it took in (with no usable list, as on an older Claude Code, an interrupted turn or a list of 64, every prompt counts as answered, as upstream). A `connect()` the caller makes starts with no prompt pending | A prompt sent while a turn runs joins it, so upstream's redo lost the turn's earlier prompts; and a prompt sent just before the client read the previous turn's result was dropped with it. B2OS sends messages into a running turn (`bar_builds` ADR 1118, design A5). Tests: a prompt that joined the turn is sent again with it after Claude Code is killed; which prompts a result leaves | none yet (an issue to open, with the two #759 findings it is near) | upstream tracks every prompt of an unfinished turn |
| One reconnect at a time: a `query()` while Claude Code is being started again only adds its prompt to the pending list, and the restart writes every pending prompt once, in order; a second reconnect joins the one running; `interrupt()` and `cancel_queued()` wait for it; `receive_messages()` reads the new connection after a reconnect started by `query()` | Three windows at `e67e446`: a `query()` during `_start`'s handshake was written twice (by `query()` and by `_start`'s loop over the live list); the query and read paths could each disconnect and start Claude Code; and after a reconnect from the query path the reader's generator ended. A caller that sends while a turn runs (a message joining it, as B2OS does) meets all three. `test_a_prompt_sent_while_claude_code_restarts_is_written_once` fails on `e67e446` | to raise upstream with the redo change above | upstream serializes reconnects |
| Public `pending_prompts` (`PendingPrompt(uuid, text)`), `restarting` and `checkpoint` on `TemporalClaudeSDKClient` | A caller that reads until every prompt it sent was taken in, or ends its own turns that way, read the private `_prompts`, `_session_id` and `_reply_id` | same | upstream exposes the pending state |
| `TemporalClaudeSDKClient.cancel_queued(uuid)` sends Claude Code's `cancel_async_message` request for a pending prompt and, when Claude Code drops it, removes it from the pending list | Dropped by the CLI, the prompt stayed pending: written again on a redo, and a loop until nothing is pending never ended. Uses the SDK's private `Query._send_control_request`, which a new SDK minor can move (pinned by `test_a_queued_prompt_can_be_cancelled_before_claude_code_reads_it`, which fails on `e67e446`) | same; and ask the SDK for a public wrapper | the SDK wraps the request and upstream exposes it |
| `TemporalClaudeSDKClient` reconnects at most 3 times within a turn | Upstream reconnects after any retryable failure, so one that keeps coming back (a sandbox answering 503 to every prompt) resends the prompt forever: 26 connections in 90 seconds on upstream's code. The cap lets it reach the caller | same follow-up on #759 | upstream bounds reconnects |
| The read Activity sends Claude Code's messages in batches: what arrives within 25 ms of the first, up to 64, one Signal each; a control request ends its batch at once | One Signal per message made each message an event, usually with its own Workflow Task: in a 50-turn B2OS history, 460 Signals, 255 of them messages nothing reads. `_receive_output` already took a list. Order is kept, and a read error still reaches the Activity after the messages before it (`tests/unit/test_batches.py`) | an issue to open (drafted for Bar) | upstream batches the read |
| `ConnectionHooks.for_workflow(message)` (the message unchanged by default) gives what the read Activity signals, after `on_message`; and a batch also stops before `BATCH_BYTES` (256 KiB of JSON), a longer message going alone | Every message signalled stays in Event History, where one payload errors at 2 MiB and warns at 512 KiB (server `limit.blobSize.*`); a Read of a PDF or a screenshot puts its base64 in the result twice, and the 08/12 batches could carry 64 such messages. A host that keeps the full message (B2OS's event log) can signal a smaller copy (`tests/unit/test_batches.py`) | the batching issue (drafted for Bar) | upstream bounds what it signals |
| `TemporalClaudeSDKClient` turns off the Claude Agent SDK's run-end ceiling in the Workflow (behind `workflow.patched("claude-agent-sdk-no-run-end-ceiling")`); Claude Code's own ceiling is left as it is | After each result the SDK sleeps the ceiling (10 minutes) while it waits for background work to end the run; in a Workflow each sleep is a durable timer, two a turn (98 of 148 timers in a 50-turn history), and in client mode nothing waits on it. Uses the private `Query._run_end_ceiling_ms` and `_clear_run_end_ceiling` (`tests/unit/test_run_end_ceiling.py`; seen in B2OS histories, which a fake model does not reproduce: the CLI still reports "running" at the result only with the real one) | same issue; and ask the SDK to skip the ceiling when no caller waits on the run's end | upstream or the SDK skips it in Workflows |
| `test_an_mcp_server_turned_off_stays_off_after_losing_claude_code` runs with `ENABLE_TOOL_SEARCH=false` | Claude Code 2.1.330 (bundled with 0.2.187) defers MCP tools behind tool search, so they're missing from every request's tool list; the test checks that list | PR #770 | #770 is released |
| The SIGTERM case of `test_losing_claude_code_during_a_model_call_repeats_the_turn` accepts a turn that isn't repeated | Claude Code 2.1.330 finishes the model call in flight when terminated, so the turn ends with its answer after one request; 2.1.301 exits at once. On 0.2.187 the test failed every time it ran alone | PR #770 | #770 is released |

Dropped after upstream's `18410c5`: our own reconnect rule and `__aenter__` (upstream's are equal), and a
transcript check in the default connector (upstream documents cross-host recovery instead; a check like it
belongs in a connector of the app's own).

History: the fork began on #759's branch (`de12d5e`, then `fc7b677`). Since #759 was squash-merged, `main`
came in through #770's branch, so the fork's history holds both.

## Not in the fork yet

From the B2OS trials (`bar_builds` ADR 1115):

- A finished tool call is not run again when a turn is redone (issue #769).
- No claude.ai connectors by default (issue #766): pass `extra_args={"strict-mcp-config": None}` meanwhile.
- Stream events kept out of the Workflow's history when a connection hook publishes them (a streamed turn is about
  160 history events against 43 unstreamed).
- A chat that waits on `all_handlers_finished()` with a stream subscriber attached must call
  `WorkflowStream.detach_pollers()` first (issue #768); a pattern for the app, not the library.

[temporalio/ai-integrations#759]: https://github.com/temporalio/ai-integrations/pull/759
