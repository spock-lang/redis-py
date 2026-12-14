"""
Regression test: _AsyncRESPBase._readline() must read until a full \r\n
terminator (matching sync SocketBuffer.readline()) instead of raising
ConnectionError when a Redis error/simple-string contains a bare \n (e.g.
multi-line Lua script errors) or when \r and \n straddle _buffer and _stream.
"""
from __future__ import annotations

import asyncio

import pytest

from redis._parsers import _AsyncRESP2Parser, _AsyncRESP3Parser
from redis.exceptions import ResponseError


class _DummyEncoder:
    def decode(self, value, force=False):
        return value


@pytest.mark.parametrize("cls", [_AsyncRESP2Parser, _AsyncRESP3Parser])
def test_async_parser_handles_multiline_error_with_bare_lf(cls) -> None:
    async def run() -> object:
        p = cls(65536)
        sr = asyncio.StreamReader()
        sr.feed_data(b"-ERR line1\nline2\r\n+NEXT\r\n")
        sr.feed_eof()
        conn = type("C", (), {"_reader": sr, "encoder": _DummyEncoder()})()
        p.on_connect(conn)
        err = await p.read_response()
        nxt = await p.read_response()
        return err, nxt

    err, nxt = asyncio.run(run())
    assert isinstance(err, ResponseError)
    assert "line1\nline2" in str(err)
    assert nxt == b"NEXT"


@pytest.mark.parametrize("cls", [_AsyncRESP2Parser, _AsyncRESP3Parser])
def test_async_parser_handles_cr_lf_split_across_buffer_and_stream(cls) -> None:
    async def run() -> object:
        p = cls(65536)
        sr = asyncio.StreamReader()
        conn = type("C", (), {"_reader": sr, "encoder": _DummyEncoder()})()
        p.on_connect(conn)
        p._buffer = b"+OK\r"
        sr.feed_data(b"\n+AFTER\r\n")
        sr.feed_eof()
        r1 = await p.read_response()
        r2 = await p.read_response()
        return r1, r2

    assert asyncio.run(run()) == (b"OK", b"AFTER")
