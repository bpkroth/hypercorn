from __future__ import annotations

from typing import cast
from unittest.mock import AsyncMock

import pytest
import trio

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.config import Config
from hypercorn.events import RawData
from hypercorn.trio.tcp_server import TCPServer
from hypercorn.trio.worker_context import WorkerContext
from ..helpers import echo_framework, empty_framework, MockSocket


@pytest.mark.trio
async def test_complets_on_half_close(nursery: trio._core._run.Nursery) -> None:
    client_stream, server_stream = trio.testing.memory_stream_pair()
    server_stream = cast("trio.SSLStream[trio.SocketStream]", server_stream)
    server_stream.socket = MockSocket()
    server = TCPServer(
        ASGIWrapper(echo_framework), Config(), WorkerContext(None), {}, server_stream
    )
    nursery.start_soon(server.run)
    await client_stream.send_all(b"GET / HTTP/1.1\r\nHost: hypercorn\r\n\r\n")
    await client_stream.send_eof()
    data = await client_stream.receive_some(1024)
    assert (
        data
        == b"HTTP/1.1 200 \r\ncontent-length: 348\r\ndate: Thu, 01 Jan 1970 01:23:20 GMT\r\nserver: hypercorn-h11\r\n\r\n"  # noqa: E501
    )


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
