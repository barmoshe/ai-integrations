"""The Activities a :class:`TemporalTransport` runs, which reach Claude Code through a :class:`Connector`."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from typing import Any

from claude_agent_sdk import ProcessError, Transport

from temporalio import activity
from temporalio.claude_agent_sdk._constants import (
    CLOSE,
    CONNECT,
    END_INPUT,
    READ,
    RESERVE_PRIVATE_TASK_QUEUE,
    WRITE,
)
from temporalio.claude_agent_sdk._heartbeat_decorator import (
    auto_heartbeater,
)
from temporalio.claude_agent_sdk._types import (
    ConnectActivityInput,
    ConnectionHooks,
    Connector,
    ReadActivityInput,
    WriteActivityInput,
)
from temporalio.exceptions import ApplicationError

BATCH_WINDOW = 0.025
"""How long the read Activity gathers Claude Code's messages into one Signal after the first."""
BATCH_LIMIT = 64
"""The most messages one Signal carries."""
BATCH_BYTES = 256 * 1024
"""The most characters of JSON one Signal carries, half the Event History's 512 KiB payload warning; a longer message goes alone."""

logger = logging.getLogger(__name__)


class TemporalTransportActivities:
    """Route transport Activities to the private Worker Entity's connections."""

    def __init__(
        self,
        connector: Connector,
        private_task_queue: str,
        max_connections: int,
        connection_hooks: type[ConnectionHooks],
    ) -> None:
        """Route Activities to connections started with ``connector``."""
        self.private_task_queue = private_task_queue
        self.max_connections = max_connections
        self._connector = connector
        self._reserve_lock = asyncio.Lock()
        self._connections: dict[str, _ClaudeCodeConnection] = {}
        self._connection_hooks = connection_hooks

    @activity.defn(name=RESERVE_PRIVATE_TASK_QUEUE)
    @auto_heartbeater
    async def reserve_private_task_queue(self, connection_id: str) -> str:
        """Reserve a connection slot and return its private task queue."""
        async with self._reserve_lock:
            if connection_id in self._connections:
                return self.private_task_queue

            if len(self._connections) >= self.max_connections:
                raise ApplicationError(
                    f"This private Worker Entity already runs its limit of {self.max_connections} Claude Code connections.",
                    non_retryable=True,
                )

            self._connections[connection_id] = _ClaudeCodeConnection(
                self._connector, self._connection_hooks()
            )
            return self.private_task_queue

    @activity.defn(name=CONNECT)
    @auto_heartbeater
    async def connect(self, connection_id: str, request: ConnectActivityInput) -> None:
        """Start Claude Code for the reserved connection."""
        await self._get_connection(connection_id).connect(request)

    @activity.defn(name=WRITE)
    @auto_heartbeater
    async def write(self, connection_id: str, request: WriteActivityInput) -> None:
        """Write to Claude Code's stdin."""
        await self._get_connection(connection_id).write(request)

    @activity.defn(name=END_INPUT)
    @auto_heartbeater
    async def end_input(self, connection_id: str) -> None:
        """Close Claude Code's stdin."""
        await self._get_connection(connection_id).end_input()

    @activity.defn(name=READ)
    @auto_heartbeater
    async def read(self, connection_id: str, request: ReadActivityInput) -> None:
        """Signal each message from Claude Code to the Workflow."""
        await self._get_connection(connection_id).read(request)

    @activity.defn(name=CLOSE)
    @auto_heartbeater
    async def close(self, connection_id: str) -> None:
        """Close Claude Code and release its slot."""
        connection = self._connections.get(connection_id)
        if connection is None:
            return

        await connection.close()
        self._connections.pop(connection_id, None)

    async def close_all(self) -> None:
        """Close every connection, logging each failure."""
        results = await asyncio.gather(
            *(self.close(connection_id) for connection_id in self._connections),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                # Log rather than raise, so the Worker's own error isn't hidden.
                logger.error(
                    "Failed to close a Claude Code connection.", exc_info=result
                )

    def _get_connection(self, connection_id: str) -> _ClaudeCodeConnection:
        connection = self._connections.get(connection_id)
        if connection is None:
            raise ApplicationError("Claude Code connection is not reserved.")
        return connection


class _ClaudeCodeConnection:
    """The process for one reserved connection."""

    def __init__(self, connector: Connector, connection_hooks: ConnectionHooks) -> None:
        self._connector = connector
        self._connection_hooks = connection_hooks
        self._close_lock = asyncio.Lock()
        self._transport: Transport | None = None
        self._query_context: Any = None
        self._input_ended = False
        self._closing = False

    async def connect(self, request: ConnectActivityInput) -> None:
        """Start Claude Code for the reservation."""
        if self._transport is None:
            self._transport = await self._connector.connect(request)

    async def write(self, request: WriteActivityInput) -> None:
        """Write to Claude Code's stdin."""
        transport = self._running_transport()
        self._query_context = request.query_context
        await transport.write(request.text)

    async def end_input(self) -> None:
        """Close Claude Code's stdin."""
        transport = self._running_transport()
        self._input_ended = True
        await transport.end_input()

    async def read(self, request: ReadActivityInput) -> None:
        """Signal each message from Claude Code to the Workflow, and fail if Claude Code exits while its input is still open."""
        info = activity.info()
        if info.workflow_id is None:
            raise ApplicationError(
                "The read Activity must be started by a Workflow.", non_retryable=True
            )

        handle = activity.client().get_workflow_handle(
            info.workflow_id, run_id=info.workflow_run_id
        )

        transport = self._running_transport()

        try:
            async for batch in _batches(transport.read_messages()):
                for message in batch:
                    # TODO: Remove the shield once https://github.com/temporalio/sdk-python/pull/2214 is released.
                    await asyncio.shield(
                        self._connection_hooks.on_message(message, self._query_context)
                    )
                await handle.signal(
                    request.signal_name,
                    [self._connection_hooks.for_workflow(message) for message in batch],
                )
        except ProcessError as error:
            if self._closing:
                return

            # An exit code below 128 is Claude Code's own failure, such as a flag
            # it rejects or a session it can't resume, which a new connection
            # would repeat. A signal, from a crash or a kill, stays retryable:
            # a negative code, or 128 plus the signal when Claude Code catches
            # it (143 for SIGTERM).
            if error.exit_code is not None and 0 < error.exit_code < 128:
                raise ApplicationError(
                    str(error), type=type(error).__name__, non_retryable=True
                ) from error
            raise
        except Exception:
            if self._closing:
                return

            raise

        if self._input_ended or self._closing:
            return

        raise ApplicationError("Claude Code's output ended.")

    async def close(self) -> None:
        """Close the process if it has started."""
        async with self._close_lock:
            if self._transport is not None:
                self._closing = True
                await self._transport.close()
                self._transport = None

    def _running_transport(self) -> Transport:
        if self._transport is None:
            raise ApplicationError(
                "No Claude Code connection established.", non_retryable=True
            )
        return self._transport


def _size(message: dict[str, Any]) -> int:
    return len(json.dumps(message, default=str))


async def _batches(
    messages: AsyncIterator[dict[str, Any]],
) -> AsyncIterator[list[dict[str, Any]]]:
    """Claude Code's messages in batches, one per Signal: what arrives within ``BATCH_WINDOW`` of the
    first, up to ``BATCH_LIMIT`` messages and ``BATCH_BYTES`` of JSON (a longer message goes alone).
    A control request ends its batch at once, since the Workflow must answer it before Claude Code
    goes on. Order is kept, and an error in reading reaches the caller after the messages read
    before it.
    """
    queue: asyncio.Queue[dict[str, Any] | BaseException | None] = asyncio.Queue()

    async def pump() -> None:
        try:
            async for message in messages:
                await queue.put(message)
        except (
            BaseException
        ) as error:  # handed over in order, after what came before it
            await queue.put(error)
        else:
            await queue.put(None)

    reader = asyncio.create_task(pump())
    carried: dict[str, Any] | None = (
        None  # read, but it would have made the last batch too long
    )
    try:
        while True:
            first = carried if carried is not None else await queue.get()
            carried = None
            if first is None:
                return
            if isinstance(first, BaseException):
                raise first
            batch = [first]
            size = _size(first)
            end: BaseException | None | bool = False
            deadline = asyncio.get_running_loop().time() + BATCH_WINDOW
            while first.get("type") != "control_request" and len(batch) < BATCH_LIMIT:
                left = deadline - asyncio.get_running_loop().time()
                if left <= 0:
                    break
                try:
                    item = await asyncio.wait_for(queue.get(), left)
                except TimeoutError:
                    break
                if item is None or isinstance(item, BaseException):
                    end = item
                    break
                if size + (item_size := _size(item)) > BATCH_BYTES:
                    carried = item
                    break
                batch.append(item)
                size += item_size
                if item.get("type") == "control_request":
                    break
            yield batch
            if end is None:
                return
            if isinstance(end, BaseException):
                raise end
    finally:
        reader.cancel()
        try:
            await reader
        except BaseException:  # noqa: BLE001  # its error was handed over, or it was cancelled
            pass
