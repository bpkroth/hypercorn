from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import trio

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.config import Config
from hypercorn.events import RawData
from hypercorn.trio.tcp_server import TCPServer
from hypercorn.trio.worker_context import WorkerContext
from ..helpers import empty_framework


@pytest.mark.trio
async def test_empty_write() -> None:
    """An empty event needs neither the send lock nor a stream write."""
    stream = AsyncMock()
    server = TCPServer(ASGIWrapper(empty_framework), Config(), WorkerContext(None), {}, stream)

    async with server.send_lock:
        await server.protocol_send(RawData(data=b""))
    await server.protocol_send(RawData(data=b"data"))
    stream.send_all.assert_awaited_once_with(b"data")


@pytest.mark.trio
async def test_cancelled_empty_write() -> None:
    """An empty write must still deliver pending cancellation."""
    server = TCPServer(ASGIWrapper(empty_framework), Config(), WorkerContext(None), {}, AsyncMock())

    with trio.CancelScope() as scope:
        scope.cancel()
        await server.protocol_send(RawData(data=b""))
    assert scope.cancelled_caught
