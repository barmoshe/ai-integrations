"""The read Activity's batches: Claude Code's messages, fewer Signals, order and errors kept."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest

from temporalio.claude_agent_sdk import ConnectionHooks
from temporalio.claude_agent_sdk._activities import BATCH_BYTES, BATCH_LIMIT, _batches


async def stream(*items: tuple[float, Any]) -> AsyncIterator[dict[str, Any]]:
    for delay, item in items:
        await asyncio.sleep(delay)
        if isinstance(item, BaseException):
            raise item
        yield item


async def collect(source: AsyncIterator[dict[str, Any]]) -> list[list[str]]:
    return [[m["id"] for m in batch] async for batch in _batches(source)]


async def test_messages_that_arrive_together_share_a_signal() -> None:
    batches = await collect(
        stream((0, {"id": "a"}), (0, {"id": "b"}), (0.2, {"id": "c"}), (0, {"id": "d"}))
    )
    assert batches == [["a", "b"], ["c", "d"]]


async def test_a_control_request_goes_out_at_once() -> None:
    batches = await collect(
        stream(
            (0, {"id": "a"}),
            (0, {"id": "ask", "type": "control_request"}),
            (0, {"id": "b"}),
        )
    )
    assert batches == [["a", "ask"], ["b"]]


async def test_a_batch_has_at_most_the_limit() -> None:
    batches = await collect(
        stream(*((0, {"id": str(i)}) for i in range(BATCH_LIMIT + 3)))
    )
    assert [len(b) for b in batches] == [BATCH_LIMIT, 3]


async def test_an_error_reaches_the_caller_after_what_came_before_it() -> None:
    seen: list[list[str]] = []
    with pytest.raises(RuntimeError, match="lost"):
        async for batch in _batches(
            stream((0, {"id": "a"}), (0, RuntimeError("lost")))
        ):
            seen.append([m["id"] for m in batch])
    assert seen == [["a"]]


async def test_a_batch_stops_short_of_the_byte_cap_and_a_long_message_goes_alone() -> (
    None
):
    third = "x" * (BATCH_BYTES // 3)
    batches = await collect(
        stream(
            (0, {"id": "a", "text": third}),
            (0, {"id": "b", "text": third}),
            (0, {"id": "c", "text": third}),
            (0, {"id": "long", "text": "x" * (2 * BATCH_BYTES)}),
            (0, {"id": "d"}),
        )
    )
    assert batches == [["a", "b"], ["c"], ["long"], ["d"]]


def test_the_workflow_gets_each_message_unchanged_by_default() -> None:
    message = {"type": "user", "message": {"content": "x" * 10}}
    assert ConnectionHooks().for_workflow(message) is message
