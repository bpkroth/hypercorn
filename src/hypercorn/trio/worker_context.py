from __future__ import annotations

from collections.abc import Awaitable, Callable

import trio

from ..typing import Event, SingleTask, TaskGroup


async def _run_task(scope: trio.CancelScope, action: Callable[[], Awaitable[None]]) -> None:
    with scope:
        await trio.lowlevel.checkpoint_if_cancelled()
        await action()


class TrioSingleTask:
    def __init__(self) -> None:
        self._handle: trio.CancelScope | None = None
        self._lock = trio.Lock()

    async def restart(self, task_group: TaskGroup, action: Callable) -> None:
        async with self._lock:
            if self._handle is not None:
                self._handle.cancel()
            # Publish the cancellation handle without waiting for the timer's first turn.
            scope = trio.CancelScope()
            task_group.spawn(_run_task, scope, action)
            self._handle = scope

    async def stop(self) -> None:
        async with self._lock:
            if self._handle is not None:
                self._handle.cancel()
            self._handle = None


class EventWrapper:
    def __init__(self) -> None:
        self._event = trio.Event()

    async def clear(self) -> None:
        self._event = trio.Event()

    async def wait(self) -> None:
        await self._event.wait()

    async def set(self) -> None:
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()


class WorkerContext:
    event_class: type[Event] = EventWrapper
    single_task_class: type[SingleTask] = TrioSingleTask

    def __init__(self, max_requests: int | None) -> None:
        self.max_requests = max_requests
        self.requests = 0
        self.terminate = self.event_class()
        self.terminated = self.event_class()

    async def mark_request(self) -> None:
        if self.max_requests is None:
            return

        self.requests += 1
        if self.requests > self.max_requests:
            await self.terminate.set()

    @staticmethod
    async def sleep(wait: float | int) -> None:
        return await trio.sleep(wait)

    @staticmethod
    def time() -> float:
        return trio.current_time()
