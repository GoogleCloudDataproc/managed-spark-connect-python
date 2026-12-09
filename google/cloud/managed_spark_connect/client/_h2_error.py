# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Minimal HTTP/2 responder for surfacing upstream auth errors to gRPC.

Why HTTP/2 instead of returning HTTP 401/403 on ``CONNECT``:
    gRPC C-core's ``HttpConnectClientHandshaker`` discards the body and reason
    phrase of any non-200 ``CONNECT`` response, maps it to ``UNAVAILABLE``
    (which PySpark retries), and puts the subchannel into ``TRANSIENT_FAILURE``
    exponential backoff. Completing a minimal HTTP/2 exchange to send a
    synthetic gRPC ``Trailers-Only`` error response followed by
    ``GOAWAY(NO_ERROR)`` preserves the upstream message and returns the channel
    straight to ``IDLE`` so the next RPC after sign-in connects immediately.

Why stdlib instead of adding ``h2``:
    Avoids adding a new runtime dependency to ``install_requires`` solely to
    emit a single un-Huffmanned, never-indexed literal header block on one error
    path. Keeping the framing isolated here also lets this module be removed
    cleanly once a direct gRPC channel replaces the local proxy.
"""

import base64
import socket
import struct
import time

WS_HTTP_TO_GRPC_STATUS = {
    401: 16,  # UNAUTHENTICATED
    403: 7,  # PERMISSION_DENIED
}

_HTTP_200_RESPONSE = b"HTTP/1.1 200 Connection Established\r\n\r\n"

_H2_CLIENT_PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
_H2_FRAME_HEADERS = 0x01
_H2_FRAME_SETTINGS = 0x04
_H2_FRAME_PING = 0x06
_H2_FRAME_GOAWAY = 0x07
_H2_FRAME_CONTINUATION = 0x09
_H2_FLAG_END_STREAM = 0x01
_H2_FLAG_ACK = 0x01
_H2_FLAG_END_HEADERS = 0x04
_H2_MAX_CLIENT_FRAME_LEN = 65536
# Leave headroom below gRPC C-core's default 8 KiB metadata limit, accounting
# for RFC 7541's 32-byte per-entry overhead.
_H2_ERROR_HPACK_MAX_BYTES = 7168
_H2_ERROR_TIMEOUT_S = 5.0
_H2_ERROR_DRAIN_TIMEOUT_S = 0.25


def _encode_hpack_int(
    value: int, prefix_bits: int, prefix_mask: int = 0
) -> bytes:
    """Encode an integer per RFC 7541 §5.1."""
    max_prefix = (1 << prefix_bits) - 1
    if value < max_prefix:
        return bytes([prefix_mask | value])
    out = bytearray([prefix_mask | max_prefix])
    value -= max_prefix
    while value >= 128:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _encode_hpack_str(data: bytes) -> bytes:
    """Encode an un-Huffmanned HPACK string literal (RFC 7541 §5.2)."""
    return _encode_hpack_int(len(data), 7, 0) + data


def _encode_hpack_never_indexed(name: bytes, value: bytes) -> bytes:
    """Encode a never-indexed literal header field (RFC 7541 §6.2.3)."""
    return b"\x10" + _encode_hpack_str(name) + _encode_hpack_str(value)


def _encode_grpc_status_details_bin(code: int, message: str) -> bytes:
    """Encode ``google.rpc.Status`` as unpadded base64.

    Emitting ``grpc-status-details-bin`` ensures PySpark's
    ``SparkConnectClient._handle_rpc_error()`` renders a clean message instead
    of falling back to raw gRPC debug output.
    """
    from google.rpc import status_pb2

    raw = status_pb2.Status(code=code, message=message).SerializeToString()
    return base64.b64encode(raw).rstrip(b"=")


def _percent_encode_grpc_message(message: str) -> bytes:
    """Percent-encode UTF-8 per the gRPC over HTTP/2 ``grpc-message`` spec."""
    out = bytearray()
    for byte in message.encode("utf-8"):
        if 0x20 <= byte <= 0x7E and byte != 0x25:
            out.append(byte)
        else:
            out.extend(f"%{byte:02X}".encode("ascii"))
    return bytes(out)


def _build_grpc_error_hpack_block(
    grpc_status: int,
    message: str,
    max_bytes: int = _H2_ERROR_HPACK_MAX_BYTES,
) -> bytes:
    """Build a Trailers-Only HPACK header block capped at ``max_bytes``."""
    status_bytes = str(grpc_status).encode("ascii")

    def encode_block(msg: str) -> bytes:
        return b"".join(
            (
                _encode_hpack_never_indexed(b":status", b"200"),
                _encode_hpack_never_indexed(
                    b"content-type", b"application/grpc"
                ),
                _encode_hpack_never_indexed(b"grpc-status", status_bytes),
                _encode_hpack_never_indexed(
                    b"grpc-message", _percent_encode_grpc_message(msg)
                ),
                _encode_hpack_never_indexed(
                    b"grpc-status-details-bin",
                    _encode_grpc_status_details_bin(grpc_status, msg),
                ),
            )
        )

    block = encode_block(message)
    if len(block) <= max_bytes:
        return block

    suffix = "..."
    lo = 0
    hi = len(message)
    best = None
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = encode_block(message[:mid] + suffix)
        if len(candidate) <= max_bytes:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    if best is not None:
        return best
    return encode_block("")


def _h2_frame(
    frame_type: int, flags: int, stream_id: int, payload: bytes = b""
) -> bytes:
    """Serialize a single HTTP/2 frame (RFC 9113 §4.1)."""
    length = len(payload)
    header = struct.pack(
        "!BBBBBI",
        (length >> 16) & 0xFF,
        (length >> 8) & 0xFF,
        length & 0xFF,
        frame_type,
        flags,
        stream_id & 0x7FFFFFFF,
    )
    return header + payload


def _recv_exact_with_deadline(sock, length: int, deadline: float):
    """Read exactly ``length`` bytes before ``deadline``, or return ``None``."""
    buf = bytearray()
    while len(buf) < length:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        sock.settimeout(remaining)
        try:
            chunk = sock.recv(length - len(buf))
        except TimeoutError:
            return None
        except OSError:
            return None
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def try_send_grpc_http2_error(
    conn,
    status_code: int,
    message: str,
    *,
    client_sock=None,
    http_200_response: bytes = _HTTP_200_RESPONSE,
) -> bool:
    """Complete a minimal HTTP/2 exchange to return a gRPC Trailers-Only error.

    Returns ``False`` only if the error could not be sent before writing
    ``HTTP/1.1 200 Connection Established`` (so the caller may fall back to
    HTTP 502). Once ``200 Connection Established`` is written, returns ``True``
    so the caller never writes an HTTP/1.1 502 onto an established HTTP/2
    stream.
    """
    grpc_status = WS_HTTP_TO_GRPC_STATUS.get(status_code)
    if grpc_status is None:
        return False
    hpack_block = _build_grpc_error_hpack_block(grpc_status, message)
    deadline = time.monotonic() + _H2_ERROR_TIMEOUT_S
    try:
        conn.settimeout(_H2_ERROR_TIMEOUT_S)
        conn.sendall(http_200_response)
    except OSError:
        return False

    read_sock = conn if client_sock is None else client_sock
    try:
        preface = _recv_exact_with_deadline(
            read_sock, len(_H2_CLIENT_PREFACE), deadline
        )
        if preface != _H2_CLIENT_PREFACE:
            return True

        # Send server empty SETTINGS so C-core HTTP/2 completes its handshake.
        conn.sendall(_h2_frame(_H2_FRAME_SETTINGS, 0x00, 0))

        target_stream_id = None
        while time.monotonic() < deadline:
            frame_hdr = _recv_exact_with_deadline(read_sock, 9, deadline)
            if frame_hdr is None:
                return True
            b0, b1, b2, ftype, flags, raw_sid = struct.unpack(
                "!BBBBBI", frame_hdr
            )
            length = (b0 << 16) | (b1 << 8) | b2
            stream_id = raw_sid & 0x7FFFFFFF
            if length > _H2_MAX_CLIENT_FRAME_LEN:
                return True
            payload = (
                _recv_exact_with_deadline(read_sock, length, deadline)
                if length
                else b""
            )
            if payload is None:
                return True

            if ftype == _H2_FRAME_SETTINGS and not (flags & _H2_FLAG_ACK):
                conn.sendall(_h2_frame(_H2_FRAME_SETTINGS, _H2_FLAG_ACK, 0))
            elif ftype == _H2_FRAME_PING and not (flags & _H2_FLAG_ACK):
                conn.sendall(
                    _h2_frame(
                        _H2_FRAME_PING,
                        _H2_FLAG_ACK,
                        0,
                        payload[:8].ljust(8, b"\x00"),
                    )
                )
            elif ftype == _H2_FRAME_HEADERS:
                # RFC 9113 §5.1.1: client-initiated stream IDs are odd > 0.
                if stream_id == 0 or stream_id % 2 == 0:
                    return True
                target_stream_id = stream_id
                while not (flags & _H2_FLAG_END_HEADERS):
                    cont_hdr = _recv_exact_with_deadline(read_sock, 9, deadline)
                    if cont_hdr is None:
                        return True
                    cb0, cb1, cb2, ctype, flags, raw_csid = struct.unpack(
                        "!BBBBBI", cont_hdr
                    )
                    clen = (cb0 << 16) | (cb1 << 8) | cb2
                    csid = raw_csid & 0x7FFFFFFF
                    if (
                        ctype != _H2_FRAME_CONTINUATION
                        or csid != target_stream_id
                        or clen > _H2_MAX_CLIENT_FRAME_LEN
                    ):
                        return True
                    if (
                        clen
                        and _recv_exact_with_deadline(read_sock, clen, deadline)
                        is None
                    ):
                        return True
                break
            elif ftype == _H2_FRAME_GOAWAY:
                return True

        if target_stream_id is None:
            return True

        # Trailers-Only gRPC error response + graceful GOAWAY(NO_ERROR) so
        # C-core gRPC returns cleanly to IDLE instead of TRANSIENT_FAILURE.
        conn.settimeout(_H2_ERROR_TIMEOUT_S)
        conn.sendall(
            _h2_frame(
                _H2_FRAME_HEADERS,
                _H2_FLAG_END_STREAM | _H2_FLAG_END_HEADERS,
                target_stream_id,
                hpack_block,
            )
            + _h2_frame(
                _H2_FRAME_GOAWAY,
                0x00,
                0,
                struct.pack("!II", target_stream_id, 0),
            )
        )
        # Half-close write side and briefly drain until the client closes so
        # unread client frames never trigger a TCP RST that drops our response.
        try:
            conn.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        drain_deadline = time.monotonic() + _H2_ERROR_DRAIN_TIMEOUT_S
        while True:
            rem = drain_deadline - time.monotonic()
            if rem <= 0:
                break
            conn.settimeout(rem)
            try:
                if not conn.recv(4096):
                    break
            except (TimeoutError, OSError):
                break
    except OSError:
        pass
    return True
