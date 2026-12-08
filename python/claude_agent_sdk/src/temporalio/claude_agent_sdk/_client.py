"""A ``ClaudeSDKClient`` that survives losing Claude Code."""

import asyncio
import dataclasses
from collections.abc import AsyncIterable, AsyncIterator, Sequence
from typing import Any, NamedTuple, Self

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    ClaudeSDKClient,
    Message,
    PermissionMode,
    ResultMessage,
    UserMessage,
)

from temporalio import workflow
from temporalio.claude_agent_sdk._constants import (
    MAX_RECONNECTS_PER_TURN,
    MAX_WORKER_CONNECT_ATTEMPTS,
)
from temporalio.claude_agent_sdk._transport import TemporalTransport, _should_raise
from temporalio.exceptions import ActivityError, ApplicationError

_LISTED_UUIDS_MAX = 64
"""Claude Code lists at most this many uuids in a result's ``user_message_uuids``."""


@dataclasses.dataclass(eq=False)  # Found by identity in the turn's list
class _Prompt:
    """A prompt of the turn in progress, kept until a result says Claude Code took it in."""

    text: str
    session_id: str
    uuid: str = ""
    """The uuid it was last written under."""
    connection: int = -1
    """The connection it was last written on; a prompt not written on the current one is written by the next start."""


class PendingPrompt(NamedTuple):
    """A prompt written to Claude Code that no result has taken in yet."""

    uuid: str
    """The uuid it was last written under, which the result that takes it in lists."""
    text: str
    """The prompt."""


def _not_taken_in(prompts: Sequence[_Prompt], result: ResultMessage) -> list[_Prompt]:
    """The prompts ``result`` doesn't list as taken in, which start the next turn.

    Without a usable list (an older Claude Code, an interrupted or failed turn, or a
    list at Claude Code's limit) the turn is taken to have answered them all.
    """
    taken_in: list[str] | None = getattr(result, "user_message_uuids", None)
    if not taken_in or len(taken_in) >= _LISTED_UUIDS_MAX:
        return []
    return [prompt for prompt in prompts if prompt.uuid not in taken_in]


async def _single(message: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
    yield message


class TemporalClaudeSDKClient(ClaudeSDKClient):
    """A ``ClaudeSDKClient`` that reconnects and repeats the turn when Claude Code is lost."""

    def __init__(
        self,
        options: ClaudeAgentOptions | None = None,
        **transport_kwargs: Any,
    ) -> None:
        """Create the client. Claude Code starts on ``connect()``.

        Args:
            options: Claude Agent SDK options.
            **transport_kwargs: Passed to :class:`TemporalTransport`.
        """
        options = options if options is not None else ClaudeAgentOptions()

        if "no-session-persistence" in options.extra_args:
            raise ApplicationError(
                "no-session-persistence is not supported: recovery resumes from the session's transcript."
            )

        self._session_id = options.resume
        self._reply_id = options.resume_session_at
        self._prompts: list[
            _Prompt
        ] = []  # Sent again, in order, if Claude Code is lost first
        self._disabled_mcp_servers: dict[str, None] = {}
        self._reconnects = 0  # Within the turn in progress
        self._connection = 0  # Counts the connections Claude Code was started on
        self._steady = asyncio.Event()  # Set while no reconnect is running
        self._steady.set()

        self._temporal_transport = TemporalTransport(options, **transport_kwargs)
        super().__init__(options, transport=self._temporal_transport)

    async def __aenter__(self) -> Self:
        """Start Claude Code, and return this client so ``query_context`` type-checks."""
        await self.connect()
        return self

    async def connect(
        self, prompt: str | AsyncIterable[dict[str, Any]] | None = None
    ) -> None:
        """Start Claude Code after the last finished turn, retrying if it fails to start."""
        if prompt is not None and not isinstance(prompt, str):
            raise ApplicationError(
                "Streamed prompts are not currently supported. Pass the prompt as a string."
            )

        # A connection the caller opens starts a turn of its own: a turn left unfinished isn't sent again.
        self._prompts = [_Prompt(prompt, "default")] if isinstance(prompt, str) else []
        try:
            await self._start()
        except ActivityError as error:
            if _should_raise(error) or not self._may_reconnect():
                raise
            await self._reconnect()

    @property
    def pending_prompts(self) -> tuple[PendingPrompt, ...]:
        """The prompts written to Claude Code that no result has taken in yet, in order."""
        return tuple(
            PendingPrompt(prompt.uuid, prompt.text) for prompt in self._prompts
        )

    @property
    def restarting(self) -> bool:
        """Whether Claude Code is being started again after it was lost."""
        return not self._steady.is_set()

    @property
    def checkpoint(self) -> tuple[str | None, str | None]:
        """The session and the last finished reply a new connection resumes at."""
        return self._session_id, self._reply_id

    async def _reconnect(self) -> None:
        """Start Claude Code again and write every pending prompt, once; a second caller waits for the first.

        A failure while doing so counts against the turn's reconnects, like the one that started it.
        """
        if not self._steady.is_set():
            await self._steady.wait()
            return
        self._steady.clear()
        try:
            while True:
                await self.disconnect()
                try:
                    await self._start()
                    return
                except ActivityError as error:
                    if _should_raise(error) or not self._may_reconnect():
                        raise
        finally:
            self._steady.set()

    async def _start(self) -> None:
        """Start Claude Code after the last finished turn and write the pending prompts, retrying if it fails to start."""
        # Resume after the last finished turn, or start a new session if none finished.
        self.options = dataclasses.replace(
            self.options, resume=self._session_id, resume_session_at=self._reply_id
        )
        self._temporal_transport.set_options(self.options)
        self._connection += 1

        # Catch Worker errors that occur after Transport.connect, such as during the SDK's initialize handshake.
        for attempt in range(MAX_WORKER_CONNECT_ATTEMPTS):
            try:
                await super().connect()
                self._no_run_end_ceiling()

                for server in self._disabled_mcp_servers:
                    await super().toggle_mcp_server(server, False)

                break
            except ActivityError as error:
                await self.disconnect()

                if attempt == MAX_WORKER_CONNECT_ATTEMPTS - 1 or _should_raise(error):
                    raise
            except BaseException:
                await self.disconnect()
                raise

        # Write each pending prompt once, a prompt queued while this runs included. A failure here
        # stops Claude Code and reaches the caller, which counts it as a reconnect.
        try:
            while unsent := [
                p for p in self._prompts if p.connection != self._connection
            ]:
                await self._send(unsent[0])
        except BaseException:
            await self.disconnect()
            raise

    def _no_run_end_ceiling(self) -> None:
        """Keep the Claude Agent SDK from timing the wait between turns.

        After each result the SDK sleeps for the run-end ceiling (10 minutes) in case background
        work keeps Claude Code "running"; in a Workflow every such sleep is a durable timer, two a
        turn, and in client mode nothing waits on it. Claude Code's own ceiling (its environment)
        is left as it is. Behind a patch, so a Workflow that recorded these timers still replays.
        """
        if (
            self._query is None
            or not workflow.in_workflow()
            or not workflow.patched("claude-agent-sdk-no-run-end-ceiling")
        ):
            return
        self._query._run_end_ceiling_ms = 0  # pyright: ignore[reportPrivateUsage]
        self._query._clear_run_end_ceiling()  # pyright: ignore[reportPrivateUsage]

    async def query(
        self,
        prompt: str | AsyncIterable[dict[str, Any]],
        session_id: str = "default",
        *,
        query_context: Any = None,
    ) -> None:
        """Send a prompt, reconnecting and sending it again if Claude Code is lost."""
        if not isinstance(prompt, str):
            raise ApplicationError(
                "Streamed prompts are not currently supported. Pass the prompt as a string."
            )

        sent = _Prompt(prompt, session_id)
        self._prompts.append(sent)
        self._temporal_transport.set_query_context(query_context)

        if not self._steady.is_set():
            return  # The reconnect in progress writes it, after the turn's earlier prompts.

        try:
            await self._send(sent)
        except ActivityError as error:
            if _should_raise(error) or not self._may_reconnect():
                raise

            # Start again: the turn's prompts, this one included, are each written once, in order.
            await self._reconnect()

    async def _send(self, prompt: _Prompt) -> None:
        """Write ``prompt`` under a new uuid, which the result that takes it in lists."""
        prompt.uuid = self._temporal_transport._workflow_uuid()  # pyright: ignore[reportPrivateUsage]
        prompt.connection = self._connection
        message = {
            "type": "user",
            "message": {"role": "user", "content": prompt.text},
            "parent_tool_use_id": None,
            "session_id": prompt.session_id,
            "uuid": prompt.uuid,
        }
        await super().query(_single(message), prompt.session_id)

    async def interrupt(self) -> None:
        """Interrupt the turn, once a reconnect in progress has finished."""
        await self._steady.wait()
        await super().interrupt()

    async def cancel_queued(self, uuid: str) -> bool:
        """Drop a pending prompt Claude Code hasn't read yet, so it never runs and isn't written again.

        Sends Claude Code's ``cancel_async_message`` request for the prompt written under ``uuid``.

        Returns:
            Whether Claude Code dropped it; a prompt it already read stays pending.
        """
        await self._steady.wait()
        if self._query is None:
            return False
        response = await self._query._send_control_request(  # pyright: ignore[reportPrivateUsage]
            {"subtype": "cancel_async_message", "message_uuid": uuid}
        )
        if not response.get("cancelled"):
            return False
        self._prompts = [prompt for prompt in self._prompts if prompt.uuid != uuid]
        if not self._prompts:
            self._temporal_transport.set_query_context(None)
        return True

    async def set_permission_mode(self, mode: PermissionMode) -> None:
        """Change the permission mode, and start Claude Code with it if it is lost."""
        await super().set_permission_mode(mode)
        self.options = dataclasses.replace(self.options, permission_mode=mode)

    async def set_model(self, model: str | None = None) -> None:
        """Change the model, and start Claude Code with it if it is lost."""
        await super().set_model(model)
        self.options = dataclasses.replace(self.options, model=model)

    async def toggle_mcp_server(self, server_name: str, enabled: bool) -> None:
        """Turn an MCP server on or off, and keep it that way if Claude Code is lost."""
        await super().toggle_mcp_server(server_name, enabled)

        if enabled:
            self._disabled_mcp_servers.pop(server_name, None)
        else:
            self._disabled_mcp_servers[server_name] = None

    async def receive_messages(self) -> AsyncIterator[Message]:
        """Yield Claude Code's messages, reconnecting and repeating the turn if Claude Code is lost."""
        reply_id = None  # The latest top-level transcript entry of the turn in progress
        while True:
            await self._steady.wait()
            connection = self._connection
            try:
                async for message in super().receive_messages():
                    if (
                        isinstance(message, (AssistantMessage, UserMessage))
                        and message.parent_tool_use_id is None
                    ):
                        reply_id = message.uuid
                    elif isinstance(message, ResultMessage):
                        self._session_id = message.session_id
                        self._reply_id = reply_id or self._reply_id

                        # The session now exists, so a reconnect only resumes it. Clear the flags
                        # that start a new session, fork one, continue the latest one, or guard the
                        # first resume.
                        self.options = dataclasses.replace(
                            self.options,
                            session_id=None,
                            fork_session=False,
                            continue_conversation=False,
                            resume_drops_turn=None,
                        )

                        # A prompt the result doesn't list starts the next turn.
                        self._prompts = _not_taken_in(self._prompts, message)
                        if not self._prompts:
                            self._temporal_transport.set_query_context(None)
                        reply_id = None
                        self._reconnects = 0
                        await self._temporal_transport.after_turn()
                    yield message
                # The messages end when their connection closes: if a reconnect replaced it, read the new one.
                if not self._steady.is_set() or self._connection != connection:
                    reply_id = None
                    continue
                return
            except ActivityError as error:
                if _should_raise(error) or not self._may_reconnect():
                    raise

                await self._reconnect()
                reply_id = None

    def _may_reconnect(self) -> bool:
        """Count a reconnect, unless this turn has used them all; a failure that keeps coming back then reaches the caller."""
        if self._reconnects >= MAX_RECONNECTS_PER_TURN:
            return False
        self._reconnects += 1
        return True
