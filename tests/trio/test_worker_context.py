from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock

import pytest
import trio

from hypercorn.trio.task_group import TaskGroup
from hypercorn.trio.worker_context import TrioSingleTask


@pytest.mark.trio
async def test_restart() -> None:
    """Restart should return before the action gets its first turn."""
    task = TrioSingleTask()
    action = AsyncMock()
    async with TaskGroup() as group:
        await task.restart(group, action)
        action.assert_not_awaited()
    action.assert_awaited_once_with()


@pytest.mark.trio
@pytest.mark.parametrize("replace", [False, True])
async def test_cancel_before_start(replace: bool) -> None:
    """Stopping or replacing a queued task must prevent its action from running."""
    ready = trio.Event()

    class DelayedTaskGroup(TaskGroup):
        def spawn(self, func: Callable[..., Awaitable[None]], *args: Any) -> None:
            """Defer the first turn until the caller has stopped or replaced the task."""

            async def run() -> None:
                """Run the queued task when released."""
                await ready.wait()
                await func(*args)

            super().spawn(run)

    task = TrioSingleTask()
    first, second = AsyncMock(), AsyncMock()
    async with DelayedTaskGroup() as group:
        await task.restart(group, first)
        if replace:
            await task.restart(group, second)
        else:
            await task.stop()
        ready.set()

    first.assert_not_awaited()
    if replace:
        second.assert_awaited_once_with()


@pytest.mark.trio
async def test_restart_from_action() -> None:
    """A running timer can schedule its successor without cancelling it."""
    task = TrioSingleTask()
    successor = AsyncMock()

    async def reschedule() -> None:
        """Install another timer from the current timer callback."""
        await task.restart(group, successor)

    async with TaskGroup() as group:
        await task.restart(group, reschedule)
    successor.assert_awaited_once_with()
