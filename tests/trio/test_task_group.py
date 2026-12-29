from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import trio
import trio.testing

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.config import Config
from hypercorn.trio.task_group import TaskGroup
from hypercorn.typing import (
    ASGIReceiveCallable,
    ASGIReceiveEvent,
    ASGISendCallable,
    HTTPRequestEvent,
    HTTPScope,
    Scope,
)


@pytest.mark.trio
async def test_buffered_request_checkpoints(http_scope: HTTPScope) -> None:
    """Ready sends and receives must still check cancellation and give other tasks a turn."""
    ready = trio.Event()
    received: list[ASGIReceiveEvent] = []

    async def app(scope: Scope, receive: ASGIReceiveCallable, send: ASGISendCallable) -> None:
        await ready.wait()
        with trio.CancelScope() as reader:
            reader.cancel()
            await receive()
        assert reader.cancelled_caught
        with trio.testing.assert_checkpoints():
            received.append(await receive())
        received.append(await receive())

    body: HTTPRequestEvent = {"type": "http.request", "body": b"body", "more_body": True}
    async with TaskGroup() as group:
        put, close = await group.spawn_app(ASGIWrapper(app), Config(), http_scope, AsyncMock())
        with trio.CancelScope() as writer:
            writer.cancel()
            await put(body)
        assert writer.cancelled_caught
        with trio.testing.assert_checkpoints():
            await put(body)
        close()
        ready.set()

    assert received == [body, {"type": "http.disconnect"}]
