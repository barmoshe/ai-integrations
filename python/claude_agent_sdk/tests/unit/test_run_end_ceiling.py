"""The client keeps the Claude Agent SDK from timing the wait between turns in a Workflow."""

from __future__ import annotations

from typing import Any

import anyio
import pytest
from claude_agent_sdk._internal.query import Query

from temporalio import workflow
from temporalio.claude_agent_sdk import TemporalClaudeSDKClient


def transport() -> Any:  # noqa: ANN401
    """Enough of a transport for a Query that is never started."""
    return object()


async def test_a_query_with_no_ceiling_arms_no_sleep() -> None:
    # The SDK's own guard, which the client relies on: a ceiling of 0 arms nothing.
    query = Query(
        transport(),
        is_streaming_mode=True,
        hooks={"PreToolUse": []},
        run_end_ceiling_ms=0,
    )
    query._session_state = "running"  # pyright: ignore[reportPrivateUsage]
    query._arm_run_end_ceiling()  # pyright: ignore[reportPrivateUsage]
    assert query._run_end_ceiling_task is None  # pyright: ignore[reportPrivateUsage]


async def test_the_client_turns_the_ceiling_off_in_a_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query = Query(transport(), is_streaming_mode=True, hooks={"PreToolUse": []})
    query._session_state = "running"  # pyright: ignore[reportPrivateUsage]
    async with anyio.create_task_group():
        query._arm_run_end_ceiling()  # pyright: ignore[reportPrivateUsage]
        assert query._run_end_ceiling_task is not None  # pyright: ignore[reportPrivateUsage]
        client = object.__new__(TemporalClaudeSDKClient)
        client._query = query  # pyright: ignore[reportPrivateUsage]
        monkeypatch.setattr(workflow, "in_workflow", lambda: True)
        monkeypatch.setattr(workflow, "patched", lambda _id: True)
        client._no_run_end_ceiling()  # pyright: ignore[reportPrivateUsage]
        assert query._run_end_ceiling_ms == 0  # pyright: ignore[reportPrivateUsage]
        assert query._run_end_ceiling_task is None  # pyright: ignore[reportPrivateUsage]


async def test_outside_a_workflow_the_client_leaves_the_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query = Query(transport(), is_streaming_mode=True)
    client = object.__new__(TemporalClaudeSDKClient)
    client._query = query  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(workflow, "in_workflow", lambda: False)
    client._no_run_end_ceiling()  # pyright: ignore[reportPrivateUsage]
    assert query._run_end_ceiling_ms == 600_000  # pyright: ignore[reportPrivateUsage]
