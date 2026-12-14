"""
Regression test: _RESP3Parser and _AsyncRESP3Parser must handle RESP null bulk
strings ($-1) and null arrays (*-1) without consuming a byte from the next frame
and desynchronizing the stream, and must reject invalid negative or oversized
lengths with InvalidResponse instead of corrupting the buffer or raising
OverflowError.
"""
from __future__ import annotations

import asyncio

import pytest

from redis._parsers import _AsyncRESP2Parser, _AsyncRESP3Parser, _RESP2Parser, _RESP3Parser
from redis.exceptions import InvalidResponse


class _FakeSock:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0

    def recv(self, n: int) -> bytes:
        out = self._data[self._pos : self._pos + n]
        self._pos += len(out)
        return out

    def recv_into(self, buf, nbytes=0):
        sz = nbytes or len(buf)
        data = self.recv(sz)
        buf[: len(data)] = data
        return len(data)

    def gettimeout(self):
        return None

    def settimeout(self, t):
        pass


class _DummyEncoder:
    def decode(self, value, force=False):
        return value


def _sync_parse(cls, wire: bytes):
    p = cls(65536)
    conn = type(
        "C",
        (),
        {
            "_sock": _FakeSock(wire),
            "socket_timeout": None,
            "encoder": _DummyEncoder(),
        },
    )()
    p.on_connect(conn)
    return p.read_response()


async def _async_parse(cls, wire: bytes):
    p = cls(65536)
    sr = asyncio.StreamReader()
    sr.feed_data(wire)
    sr.feed_eof()
    conn = type("C", (), {"_reader": sr, "encoder": _DummyEncoder()})()
    p.on_connect(conn)
    return await p.read_response()


def test_sync_resp3_null_bulk_and_array_do_not_desync_stream() -> None:
    wire = b"%2\r\n+a\r\n$-1\r\n+b\r\n,1.5\r\n"
    assert _sync_parse(_RESP3Parser, wire) == {b"a": None, b"b": 1.5}
    assert _sync_parse(_RESP3Parser, b"*-1\r\n") is None


def test_async_resp3_null_bulk_and_array_do_not_desync_stream() -> None:
    wire = b"%2\r\n+a\r\n$-1\r\n+b\r\n,1.5\r\n"
    assert asyncio.run(_async_parse(_AsyncRESP3Parser, wire)) == {b"a": None, b"b": 1.5}
    assert asyncio.run(_async_parse(_AsyncRESP3Parser, b"*-1\r\n")) is None


@pytest.mark.parametrize("wire", [b"$-2\r\n", b"$-3\r\n+OK\r\n", b"*-2\r\n", b"$99999999999999999999\r\n"])
@pytest.mark.parametrize("cls", [_RESP2Parser, _RESP3Parser])
def test_sync_parsers_reject_invalid_negative_and_oversized_lengths(cls, wire: bytes) -> None:
    with pytest.raises(InvalidResponse):
        _sync_parse(cls, wire)


@pytest.mark.parametrize("wire", [b"$-2\r\n", b"$-3\r\n+OK\r\n", b"*-2\r\n", b"$99999999999999999999\r\n"])
@pytest.mark.parametrize("cls", [_AsyncRESP2Parser, _AsyncRESP3Parser])
def test_async_parsers_reject_invalid_negative_and_oversized_lengths(cls, wire: bytes) -> None:
    with pytest.raises(InvalidResponse):
        asyncio.run(_async_parse(cls, wire))
