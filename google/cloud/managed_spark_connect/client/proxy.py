# Copyright 2024 Google LLC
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
import base64
import calendar
import contextlib
import datetime
import errno
import hmac
import logging
import os
import re
import secrets
import socket
import struct
import threading
import time

import websockets.exceptions
import websockets.sync.client as websocketclient

from google import auth as googleauth
from google.auth.transport import requests as googleauthrequests

from google.cloud.managed_spark_connect import environment
from google.cloud.managed_spark_connect.instrumentation import NOOP_RECORDER

logger = logging.getLogger(__name__)

_DEFAULT_SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
_AUTH_LOCK = threading.RLock()
_CREDENTIALS_CACHE = {}

RECV_BUFFER_SIZE = 65536
MAX_WS_MESSAGE_SIZE = 64 * 1024 * 1024
# How long the gRPC-side socket and the websocket may block in one call.
SOCKET_TIMEOUT_S = 10
WS_RECV_TIMEOUT_S = 60

# Local HTTP CONNECT proxy authentication parameters.
_HTTP_CONNECT_TARGET = "managed-spark-connect-proxy.invalid:443"
_HTTP_CONNECT_TIMEOUT_S = 5.0
_HTTP_CONNECT_MAX_HEADER_BYTES = 4096
_MAX_CONCURRENT_HANDSHAKES = 32
_PROXY_AUTH_USER = "msc"

# RFC 9110 §5.6.2 token characters for header names, and printable ASCII + HTAB
# for header field values (rejecting ASCII control characters).
_HTTP_TOKEN_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_HTTP_FIELD_VALUE_RE = re.compile(r"^[\t\x20-\x7e]*$")

# Transient accept() errnos that should back off briefly instead of killing the
# accept loop (e.g. FD exhaustion under a local connection flood).
_TRANSIENT_ACCEPT_ERRNOS = frozenset(
    code
    for name in (
        "EMFILE",
        "ENFILE",
        "ENOBUFS",
        "ENOMEM",
        "ECONNABORTED",
        "ECONNRESET",
    )
    if (code := getattr(errno, name, None)) is not None
)

_HTTP_200_RESPONSE = b"HTTP/1.1 200 Connection Established\r\n\r\n"
_HTTP_400_RESPONSE = b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n"
_HTTP_405_RESPONSE = (
    b"HTTP/1.1 405 Method Not Allowed\r\n"
    b"Allow: CONNECT\r\n"
    b"Connection: close\r\n\r\n"
)
_HTTP_407_RESPONSE = (
    b"HTTP/1.1 407 Proxy Authentication Required\r\n"
    b'Proxy-Authenticate: Basic realm="managed-spark-connect"\r\n'
    b"Connection: close\r\n\r\n"
)
_HTTP_431_RESPONSE = (
    b"HTTP/1.1 431 Request Header Fields Too Large\r\n"
    b"Connection: close\r\n\r\n"
)
_HTTP_502_RESPONSE = b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n"

CLIENT_TO_SERVER = "client_to_server"
SERVER_TO_CLIENT = "server_to_client"

_MAX_EVENT_MESSAGE_CHARS = 200

# Cut a connection whose server stays silent this long while a result stream
# is waiting for its next response (see forward_bytes). 0 disables.
#
# While WebSocket keepalive catches a dead first-hop peer in ~80 s, a backend
# tunnel or HTTP/2 stream behind an open WebSocket frontend can stall silently
# while PONGs keep flowing. Spark Connect sends progress updates while tasks
# run and rotates reattachable streams every 120 s (senderMaxStreamDuration=2m)
# even when idle, while detached operations are evicted after
# spark.connect.execute.manager.detachedTimeout (5m by default on unmodified
# servers). Because recv() polls every WS_RECV_TIMEOUT_S (60 s), 150 s (> 120 s
# stream rotation) typically cuts a silent stream within 150-210 s, leaving
# time to reconnect and send ReattachExecute before a 5m server timeout expires.
_SILENCE_LIMIT_ENV = "MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S"
_DEFAULT_SILENCE_LIMIT_S = 150.0


def file_stat_stamp(path):
    """Return a lightweight stat fingerprint for ``path``, or ``None`` if absent."""
    if not path:
        return None
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_ctime_ns, st.st_size, st.st_ino, st.st_dev)


def _default_adc_file_path():
    """Return the credentials file path consulted by ``google.auth.default()``.

    Pure Python (environment variables and path joins only); never spawns a
    subprocess.
    """
    explicit = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or ""
    if explicit:
        return explicit
    try:
        from google.auth import _cloud_sdk

        return _cloud_sdk.get_application_default_credentials_path()
    except Exception:
        pass
    config_dir = os.environ.get("CLOUDSDK_CONFIG")
    if not config_dir:
        if os.name == "nt":
            appdata = os.environ.get("APPDATA")
            if appdata:
                config_dir = os.path.join(appdata, "gcloud")
            else:
                config_dir = os.path.join(
                    os.environ.get("SystemDrive", "C:"), "\\", "gcloud"
                )
        else:
            config_dir = os.path.join(
                os.path.expanduser("~"), ".config", "gcloud"
            )
    return os.path.join(config_dir, "application_default_credentials.json")


def adc_file_stamp():
    """Return ``(abs_path, file_stat_stamp)`` for the current default ADC file."""
    adc_path = _default_adc_file_path()
    return (os.path.abspath(adc_path), file_stat_stamp(adc_path))


def clear_credentials_cache():
    """Clear process-wide cached Application Default Credentials."""
    with _AUTH_LOCK:
        _CREDENTIALS_CACHE.clear()


def _evict_credentials(creds):
    """Remove cached entries pointing to ``creds`` without disturbing newer loads."""
    with _AUTH_LOCK:
        stale_keys = [
            key
            for key, (_, loaded) in _CREDENTIALS_CACHE.items()
            if loaded[0] is creds
        ]
        for key in stale_keys:
            del _CREDENTIALS_CACHE[key]


def get_default_credentials(scopes=None):
    """Obtain Application Default Credentials with Cloud Platform scopes."""
    scopes_tuple = tuple(scopes) if scopes is not None else _DEFAULT_SCOPES
    auth_default = googleauth.default
    cache_key = (
        auth_default,
        scopes_tuple,
        os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"),
        os.environ.get("CLOUDSDK_CONFIG"),
        os.environ.get("APPDATA"),
        os.environ.get("GOOGLE_CLOUD_PROJECT"),
        os.environ.get("GOOGLE_CLOUD_QUOTA_PROJECT"),
        os.environ.get("GCLOUD_PROJECT"),
        os.environ.get("DEVSHELL_PROJECT_ID"),
        os.environ.get("HOME"),
    )
    with _AUTH_LOCK:
        # Stat before reading so a concurrent credential file rewrite is never
        # tagged with a newer post-read fingerprint.
        adc_stamp = adc_file_stamp()
        entry = _CREDENTIALS_CACHE.get(cache_key)
        if entry is not None and entry[0] == adc_stamp:
            return entry[1]
        loaded = auth_default(scopes=list(scopes_tuple))
        _CREDENTIALS_CACHE[cache_key] = (adc_stamp, loaded)
        return loaded


def _expiry_wall_ns(creds):
    """``creds.expiry`` (a naive UTC datetime in google-auth) as epoch ns."""
    expiry = getattr(creds, "expiry", None)
    if not isinstance(expiry, datetime.datetime):
        return None
    # Integer arithmetic: a float timestamp loses sub-microsecond precision.
    # utctimetuple() treats a naive datetime as UTC and converts an aware one.
    try:
        seconds = calendar.timegm(expiry.utctimetuple())
    except (OSError, OverflowError, ValueError):
        return None
    return seconds * 10**9 + expiry.microsecond * 1000


def get_refreshed_credentials(
    recorder=NOOP_RECORDER, scopes=None, *, stale_token=None
):
    """Obtain and refresh Application Default Credentials for bearer-token auth.

    When ``stale_token`` is given, also force a refresh if the cached
    credentials still hold that exact token (for example, after an HTTP 401),
    so concurrent callers racing on the same stale token perform only one
    refresh under ``_AUTH_LOCK``.

    With instrumentation on, an ``auth.token_refreshed`` event (attrs
    ``expiry_wall_ns`` of the new token and ``had_token``, whether a token
    existed before) is emitted whenever a refresh actually happened.
    """
    with recorder.span("auth.default"):
        creds, _ = get_default_credentials(scopes=scopes)
    with recorder.span("auth.refresh"):
        refreshed_attrs = None
        with _AUTH_LOCK:
            if not (creds.valid and creds.token) or (
                stale_token is not None and creds.token == stale_token
            ):
                had_token = bool(creds.token)
                try:
                    creds.refresh(googleauthrequests.Request())
                except Exception:
                    _evict_credentials(creds)
                    raise
                if recorder.enabled:
                    refreshed_attrs = (
                        _expiry_wall_ns(creds),
                        had_token,
                    )
        if refreshed_attrs is not None:
            recorder.event(
                "auth.token_refreshed",
                expiry_wall_ns=refreshed_attrs[0],
                had_token=refreshed_attrs[1],
            )
    return creds


class bridged_socket(object):
    """Socket-like object that uses a websocket-over-TCP Bridge transport.

    See: https://github.com/google/inverting-proxy/tree/master/utils/tcpbridge

    Args:
        websocket_conn: The connected WebSocket.
        waiting_since: Optional zero-argument callable returning the
            ``time.monotonic()`` at which the longest-waiting consumer of a
            reattachable result stream started waiting for its next
            response, or ``None`` if no consumer is waiting. When set,
            forward_bytes cuts the connection if nothing has been received
            for too long while a consumer waits (see
            ``MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S``). Wrappers around
            this socket that delegate attribute access keep the cut armed.
    """

    def __init__(self, websocket_conn, waiting_since=None):
        self._conn = websocket_conn
        self.waiting_since = waiting_since

    def recv(self, buff_size):
        # N.B. The websockets [recv method](https://websockets.readthedocs.io/en/stable/reference/sync/client.html#websockets.sync.client.ClientConnection.recv)
        # does not support the buff_size parameter, but it does add a `timeout` keyword parameter not supported by normal
        # socket objects.
        #
        # We set that timeout to 60 seconds to prevent any scenarios where we wind up stuck waiting for a message from a websocket connection
        # that never comes.
        msg = self._conn.recv(timeout=WS_RECV_TIMEOUT_S)
        return bytes.fromhex(msg)

    def send(self, msg_bytes):
        msg = bytes.hex(msg_bytes)
        self._conn.send(msg)
        return len(msg_bytes)

    def close(self):
        return self._conn.close()

    def close_abrupt(self):
        """Close the WebSocket without waiting for a Close handshake."""
        try:
            self._conn.close_socket()
        except Exception:
            pass
        try:
            return self._conn.close()
        except Exception:
            return None


class SendTimeout(Exception):
    """Sending one frame timed out on every retry."""


class _WebSocketHttpError(Exception):
    """Upstream WebSocket handshake rejected with a plain-text HTTP body."""

    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        self.message = message
        super().__init__(f"HTTP {status_code}: {message}")


_WS_HTTP_TO_GRPC_STATUS = {
    401: 16,  # UNAUTHENTICATED
    403: 7,  # PERMISSION_DENIED
}

_WS_ERROR_BODY_MAX_BYTES = 16384
_REJECTED_WS_MEDIA_TYPES = frozenset(
    (
        "text/html",
        "application/xhtml+xml",
        "application/octet-stream",
    )
)
_REJECTED_WS_MEDIA_PREFIXES = (
    "image/",
    "audio/",
    "video/",
    "font/",
)

_HTML_TAG_START_RE = re.compile(
    r"(?:<!doctype\s+html\b|<html\b|<head\b|<body\b)",
    re.IGNORECASE,
)
_UNSAFE_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]")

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
_H2_ERROR_HPACK_MAX_BYTES = 7168
_H2_ERROR_TIMEOUT_S = 5.0
_H2_ERROR_DRAIN_TIMEOUT_S = 0.25


def _http_status_of(exc):
    """The HTTP status of a failed websocket handshake, if the error has one."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return status if isinstance(status, int) else None


def _looks_like_html(text: str) -> bool:
    """Return True if ``text`` starts with an HTML/XHTML document."""
    pos = 0
    length = len(text)
    if pos < length and text[pos] == "\ufeff":
        pos += 1
    while pos < length:
        while pos < length and text[pos].isspace():
            pos += 1
        if text.startswith("<!--", pos):
            end = text.find("-->", pos + 4)
            if end == -1:
                return False
            pos = end + 3
            continue
        if (
            text[pos : pos + 5].lower() == "<?xml"
            and pos + 5 < length
            and (text[pos + 5].isspace() or text[pos + 5] == "?")
        ):
            end = text.find("?>", pos + 5)
            if end == -1:
                return False
            pos = end + 2
            continue
        break
    return bool(_HTML_TAG_START_RE.match(text, pos))


def _extract_ws_error_body(exc):
    """Extract and sanitize a plain-text body from a rejected WS handshake.

    Returns ``None`` when the response has no body, carries HTML/XHTML or
    binary media, or is empty after stripping unsafe control characters, so
    callers fall back to the existing HTTP 502 response.
    """
    response = getattr(exc, "response", None)
    if response is None:
        return None
    headers = getattr(response, "headers", None)
    if headers is not None and callable(getattr(headers, "get", None)):
        try:
            content_type = headers.get("content-type") or headers.get(
                "Content-Type"
            )
        except Exception:
            content_type = None
        if isinstance(content_type, str):
            media_type = content_type.split(";", 1)[0].strip().lower()
            if media_type in _REJECTED_WS_MEDIA_TYPES or media_type.startswith(
                _REJECTED_WS_MEDIA_PREFIXES
            ):
                return None
    body = getattr(response, "body", None)
    if isinstance(body, (bytes, bytearray, memoryview)):
        raw = bytes(body[:_WS_ERROR_BODY_MAX_BYTES])
        text = raw.decode("utf-8", errors="replace")
    elif isinstance(body, str):
        text = body[:_WS_ERROR_BODY_MAX_BYTES]
    else:
        return None
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = _UNSAFE_CONTROL_RE.sub("", text).strip().lstrip("\ufeff").strip()
    if not text or _looks_like_html(text):
        return None
    return text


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


def _encode_protobuf_varint(value: int) -> bytes:
    """Encode a non-negative integer as a protobuf base-128 varint."""
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _encode_grpc_status_details_bin(code: int, message: str) -> bytes:
    """Encode ``google.rpc.Status`` as unpadded base64."""
    proto = bytearray()
    if code:
        proto.append(0x08)  # field 1 (code), varint
        proto.extend(_encode_protobuf_varint(code))
    msg_bytes = message.encode("utf-8")
    if msg_bytes:
        proto.append(0x12)  # field 2 (message), length-delimited
        proto.extend(_encode_protobuf_varint(len(msg_bytes)))
        proto.extend(msg_bytes)
    return base64.b64encode(bytes(proto)).rstrip(b"=")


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


def _try_send_grpc_http2_error(
    conn, leftover: bytes, exc: _WebSocketHttpError
) -> bool:
    """Complete a minimal HTTP/2 exchange to return a gRPC Trailers-Only error.

    Returns ``False`` only if the error could not be sent before writing
    ``HTTP/1.1 200 Connection Established`` (so the caller may fall back to
    ``_HTTP_502_RESPONSE``). Once ``200 Connection Established`` is written,
    returns ``True`` so the caller never writes an HTTP/1.1 502 onto an
    established HTTP/2 stream.
    """
    grpc_status = _WS_HTTP_TO_GRPC_STATUS.get(exc.status_code)
    if grpc_status is None:
        return False
    hpack_block = _build_grpc_error_hpack_block(grpc_status, exc.message)
    deadline = time.monotonic() + _H2_ERROR_TIMEOUT_S
    try:
        conn.settimeout(_H2_ERROR_TIMEOUT_S)
        conn.sendall(_HTTP_200_RESPONSE)
    except OSError:
        return False

    client_sock = _PrefixedSocket(conn, leftover) if leftover else conn
    try:
        preface = _recv_exact_with_deadline(
            client_sock, len(_H2_CLIENT_PREFACE), deadline
        )
        if preface != _H2_CLIENT_PREFACE:
            return True

        # Send server empty SETTINGS so C-core HTTP/2 completes its handshake.
        conn.sendall(_h2_frame(_H2_FRAME_SETTINGS, 0x00, 0))

        target_stream_id = None
        while time.monotonic() < deadline:
            frame_hdr = _recv_exact_with_deadline(client_sock, 9, deadline)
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
                _recv_exact_with_deadline(client_sock, length, deadline)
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
                    cont_hdr = _recv_exact_with_deadline(
                        client_sock, 9, deadline
                    )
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
                        and _recv_exact_with_deadline(
                            client_sock, clen, deadline
                        )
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


def _open_websocket(hostname, path, token, recorder):
    with recorder.span("ws.handshake"):
        return websocketclient.connect(
            f"wss://{hostname}/{path}",
            additional_headers={"Authorization": f"Bearer {token}"},
            open_timeout=30,
            # Don't wait the default 10 s for a Close handshake from a
            # backend that has already broken or reset.
            close_timeout=3,
            compression=None,
            max_size=MAX_WS_MESSAGE_SIZE,
            # Unbounded in websockets so a slow gRPC consumer does not
            # pause the WS reader thread and starve keepalive PONGs;
            # memory remains bounded by HTTP/2 flow-control windows.
            # Trade-off: more of a result can sit between the server
            # and pyspark, and the server may already have trimmed it
            # from its reattach buffer if the stream then breaks
            # (see client/reattach_patch.py).
            max_queue=None,
            # A PONG queues behind the data frames the server is
            # already sending, so it can arrive late on a saturated
            # link. A dead peer is still detected within
            # ping_interval (20 s) + ping_timeout.
            ping_timeout=60,
        )


def _shutdown_and_close(*socks):
    """Shut down both directions of each socket (if supported), then close it.

    The shutdown wakes a peer thread blocked in ``recv()`` on the same socket
    immediately, instead of leaving it to wait for its socket timeout.
    """
    for sock in socks:
        shutdown = getattr(sock, "shutdown", None)
        if callable(shutdown):
            try:
                shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
        try:
            sock.close()
        except Exception:
            pass


def _short_message(exc):
    message = str(exc)
    if len(message) > _MAX_EVENT_MESSAGE_CHARS:
        return message[:_MAX_EVENT_MESSAGE_CHARS]
    return message


def connect_tcp_bridge(hostname, recorder=NOOP_RECORDER, conn_number=None):
    """Create a socket-like connection to the given hostname using websocket.

    The backend server connected to over the websocket connection must be
    running the TCP-bridge backend corresponding to this frontend.

    Args:
        hostname: The hostname of the server running the TCP-bridge backend.
        recorder: Instrumentation recorder for the ``proxy.ws_connect`` span
            (and a ``proxy.ws_connect_failed`` event when it fails).
        conn_number: The proxy connection this websocket serves, if any.

    Returns:
        A socket-like object with `recv` and `send` methods.
    """
    path = "tcp-over-websocket-bridge/35218cb7-1201-4940-89e8-48d8f03fed96"
    with recorder.span("proxy.ws_connect", conn=conn_number, host=hostname):
        creds = None
        try:
            creds = get_refreshed_credentials(recorder=recorder)
            sent_token = getattr(creds, "token", None)
            try:
                return _open_websocket(hostname, path, sent_token, recorder)
            except Exception as exc:
                http_status = _http_status_of(exc)
                if (
                    http_status == 401
                    and creds is not None
                    and _extract_ws_error_body(exc) is not None
                ):
                    refreshed_creds = None
                    try:
                        refreshed_creds = get_refreshed_credentials(
                            recorder=recorder, stale_token=sent_token
                        )
                    except Exception:
                        logger.debug(
                            "Credential refresh after WebSocket 401 failed",
                            exc_info=True,
                        )
                    refreshed_token = (
                        getattr(refreshed_creds, "token", None)
                        if refreshed_creds is not None
                        else None
                    )
                    if (
                        isinstance(refreshed_token, str)
                        and refreshed_token
                        and refreshed_token != sent_token
                    ):
                        creds = refreshed_creds
                        return _open_websocket(
                            hostname, path, refreshed_token, recorder
                        )
                    if refreshed_creds is not None:
                        _evict_credentials(refreshed_creds)
                raise
        except Exception as exc:
            http_status = _http_status_of(exc)
            if http_status == 401 and creds is not None:
                _evict_credentials(creds)
            if recorder.enabled:
                recorder.event(
                    "proxy.ws_connect_failed",
                    conn=conn_number,
                    error_type=type(exc).__name__,
                    http_status=http_status,
                )
            if http_status in _WS_HTTP_TO_GRPC_STATUS:
                body = _extract_ws_error_body(exc)
                if body is not None:
                    raise _WebSocketHttpError(http_status, body) from exc
            raise


class _DirectionStats:
    """Byte and frame counters for one forwarding direction.

    Each direction is driven by exactly one thread, so plain attributes are
    enough; the totals are read only after both threads have finished.
    """

    __slots__ = ("bytes", "frames")

    def __init__(self):
        self.bytes = 0
        self.frames = 0


def _emit_eof(recorder, conn, direction, stats, start_mono_ns, **extra):
    if not recorder.enabled:
        return
    recorder.event(
        "proxy.eof",
        conn=conn,
        direction=direction,
        bytes_forwarded=stats.bytes if stats else 0,
        age_ns=(
            None
            if start_mono_ns is None
            else time.perf_counter_ns() - start_mono_ns
        ),
        **extra,
    )


def forward_bytes(
    name,
    from_sock,
    to_sock,
    stats=None,
    recorder=NOOP_RECORDER,
    conn=None,
    direction=None,
    start_mono_ns=None,
):
    """Continuously stream bytes from the `from_sock` to the `to_sock`.

    This method terminates when either the `from_sock` is closed (causing
    it to return a Falsy value from its `recv` method), or the first time
    it hits an exception.

    In the ``server_to_client`` direction, if `from_sock` has a callable
    ``waiting_since`` attribute (see :class:`bridged_socket`), a consumer
    waiting for the next response of a reattachable result stream arms the
    silence cut: if nothing has been received for
    ``MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S`` seconds, all of them while
    that consumer waited, both sockets are closed. The server ends those
    streams every couple of minutes even when it has nothing to send, so
    that much silence means the connection is wedged; other RPCs, which can
    legitimately be silent for a long time, never arm the cut. The check
    runs on each receive timeout, so the cut happens up to
    ``WS_RECV_TIMEOUT_S`` after the limit.

    This method is intended to be run in a separate thread of execution.

    Args:
        name: forwarding thread name
        from_sock: A socket-like object to stream bytes from.
        to_sock: A socket-like object to stream bytes to.
        stats: Optional :class:`_DirectionStats` to count what was forwarded.
        recorder: Instrumentation recorder for the ``proxy.eof``,
            ``proxy.socket_timeout``, ``proxy.forward_error`` and
            ``proxy.silence_cut`` events.
        conn: The proxy connection number, for the events.
        direction: ``client_to_server`` or ``server_to_client``.
        start_mono_ns: ``perf_counter_ns`` at which the connection was
            accepted, for ``age_ns`` on ``proxy.eof``.
    """
    silence_limit_s = environment.env_float(
        _SILENCE_LIMIT_ENV, default=_DEFAULT_SILENCE_LIMIT_S, min_value=0.0
    )
    waiting_since = None
    if direction == SERVER_TO_CLIENT and silence_limit_s > 0:
        waiting_since = getattr(from_sock, "waiting_since", None)
        if not callable(waiting_since):
            waiting_since = None
    last_rx = time.monotonic()

    while True:
        try:
            bs = from_sock.recv(RECV_BUFFER_SIZE)
            last_rx = time.monotonic()
            if not bs:
                _emit_eof(recorder, conn, direction, stats, start_mono_ns)
                _shutdown_and_close(to_sock, from_sock)
                return
            frame_len = len(bs)
            attempt = 0
            while bs and (attempt < 10):
                attempt += 1
                try:
                    sent = to_sock.send(bs)
                    if sent == 0:
                        raise ConnectionError(
                            f"Socket connection broken while forwarding for {name}"
                        )
                    if isinstance(sent, int) and 0 < sent < len(bs):
                        bs = bs[sent:]
                        attempt = 0
                    else:
                        bs = None
                except TimeoutError:
                    # On timeouts during a send, we retry just the send
                    # to make sure we don't lose any bytes. (Only the gRPC-side
                    # TCP socket has a send timeout; a websocket send has none.)
                    if recorder.enabled:
                        recorder.event(
                            "proxy.socket_timeout",
                            conn=conn,
                            direction=direction,
                            timeout_s=(
                                to_sock.gettimeout()
                                if isinstance(
                                    to_sock, (socket.socket, _PrefixedSocket)
                                )
                                else None
                            ),
                        )
            if bs:
                raise SendTimeout(f"Failed to forward bytes for {name}")
            if stats is not None:
                stats.bytes += frame_len
                stats.frames += 1
        except TimeoutError:
            # On timeouts during a receive, we retry the entire flow. These
            # are routine polls of an idle connection, so no event, unless
            # the server has been silent too long while a consumer waits.
            since = waiting_since() if waiting_since is not None else None
            if since is not None:
                # Silence from before the consumer started waiting doesn't
                # count: the server may have been blocked by flow control.
                silent_s = time.monotonic() - max(last_rx, since)
                if silent_s >= silence_limit_s:
                    logger.warning(
                        f"[{name}] Silence limit exceeded"
                        f" ({silent_s:.1f}s >= {silence_limit_s}s)"
                    )
                    if recorder.enabled:
                        recorder.event(
                            "proxy.silence_cut",
                            conn=conn,
                            silent_s=silent_s,
                        )
                    _shutdown_and_close(to_sock, from_sock)
                    return
        except Exception as ex:
            logger.debug(f"[{name}] Exception forwarding bytes: {ex}")
            if recorder.enabled:
                if isinstance(ex, websockets.exceptions.ConnectionClosed):
                    # The websocket's way of saying the remote end closed.
                    rcvd = getattr(ex, "rcvd", None)
                    _emit_eof(
                        recorder,
                        conn,
                        direction,
                        stats,
                        start_mono_ns,
                        error_type=type(ex).__name__,
                        close_code=getattr(rcvd, "code", None),
                    )
                else:
                    recorder.event(
                        "proxy.forward_error",
                        conn=conn,
                        direction=direction,
                        error_type=type(ex).__name__,
                        message=_short_message(ex),
                    )
            _shutdown_and_close(to_sock, from_sock)
            return


def connect_sockets(
    conn_number, from_sock, to_sock, span=None, recorder=NOOP_RECORDER
):
    """Create a connection between the two given ports.

    This method continuously streams bytes in both directions between the
    given `from_sock` and `to_sock` socket-like objects.

    The caller is responsible for creating and closing the supplied sockets.
    When ``span`` is given, ``bytes_out``/``frames_out`` (``from_sock`` to
    ``to_sock``) and ``bytes_in``/``frames_in`` (the other way) are set on
    it once both directions have finished. ``recorder`` receives the
    per-direction events of :func:`forward_bytes`.
    """
    track_stats = span is not None or recorder.enabled
    out_stats = _DirectionStats() if track_stats else None
    in_stats = _DirectionStats() if track_stats else None
    start_mono_ns = getattr(span, "start_mono_ns", None)
    if start_mono_ns is None and track_stats:
        start_mono_ns = time.perf_counter_ns()
    forward_name = f"{conn_number}-forward"
    t1 = threading.Thread(
        name=forward_name,
        target=forward_bytes,
        args=[forward_name, from_sock, to_sock, out_stats],
        kwargs=dict(
            recorder=recorder,
            conn=conn_number,
            direction=CLIENT_TO_SERVER,
            start_mono_ns=start_mono_ns,
        ),
        daemon=True,
    )
    t1.start()
    backward_name = f"{conn_number}-backward"
    t2 = threading.Thread(
        name=backward_name,
        target=forward_bytes,
        args=[backward_name, to_sock, from_sock, in_stats],
        kwargs=dict(
            recorder=recorder,
            conn=conn_number,
            direction=SERVER_TO_CLIENT,
            start_mono_ns=start_mono_ns,
        ),
        daemon=True,
    )
    t2.start()
    t1.join()
    t2.join()
    if span is not None:
        span.set(
            bytes_in=in_stats.bytes,
            bytes_out=out_stats.bytes,
            frames_in=in_stats.frames,
            frames_out=out_stats.frames,
        )


class ProxyAuthError(Exception):
    """An incoming local proxy connection failed HTTP CONNECT authentication."""

    def __init__(self, message, response=None, code=None):
        super().__init__(message)
        self.response = response
        self.code = code


def _make_proxy_auth_header(auth_token):
    """Build the expected ``Proxy-Authorization`` header value for ``auth_token``."""
    if not isinstance(auth_token, str) or not auth_token:
        raise ValueError("auth_token must be a non-empty string")
    if not all(0x21 <= ord(ch) <= 0x7E and ch != ":" for ch in auth_token):
        raise ValueError(
            "auth_token must contain only printable ASCII characters without ':'"
        )
    raw = f"{_PROXY_AUTH_USER}:{auth_token}".encode("ascii")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def _try_send_http_response(conn, payload):
    """Best-effort send of a short HTTP error response before closing ``conn``."""
    try:
        conn.settimeout(1.0)
        conn.sendall(payload)
    except Exception:
        pass


class _PrefixedSocket:
    """Socket wrapper yielding buffered pipelined bytes before ``recv``."""

    def __init__(self, sock, prefix):
        self._sock = sock
        self._prefix = memoryview(prefix)

    def recv(self, buf_size):
        if len(self._prefix) > 0:
            chunk = bytes(self._prefix[:buf_size])
            self._prefix = self._prefix[len(chunk) :]
            return chunk
        return self._sock.recv(buf_size)

    def __getattr__(self, name):
        return getattr(self._sock, name)


def _read_connect_headers(conn, timeout_s):
    """Read one bounded HTTP header block terminated by ``\\r\\n\\r\\n``.

    Returns:
        ``(raw_headers, leftover)`` where ``raw_headers`` excludes the
        terminating ``\\r\\n\\r\\n`` and ``leftover`` holds any pipelined bytes
        received in the same ``recv()`` call.
    """
    deadline = time.monotonic() + timeout_s
    buf = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ProxyAuthError(
                "HTTP CONNECT handshake timed out", code="timeout"
            )
        try:
            conn.settimeout(remaining)
            chunk = conn.recv(_HTTP_CONNECT_MAX_HEADER_BYTES - len(buf))
        except (TimeoutError, socket.timeout) as exc:
            raise ProxyAuthError(
                "HTTP CONNECT handshake timed out", code="timeout"
            ) from exc
        except OSError as exc:
            raise ProxyAuthError(
                "socket error during HTTP CONNECT handshake: "
                f"{type(exc).__name__}",
                code="socket_error",
            ) from exc
        if not chunk:
            raise ProxyAuthError(
                "client closed before completing HTTP CONNECT handshake",
                code="closed",
            )
        buf.extend(chunk)
        header_end = buf.find(b"\r\n\r\n")
        if header_end != -1:
            return bytes(buf[:header_end]), bytes(buf[header_end + 4 :])
        if len(buf) >= _HTTP_CONNECT_MAX_HEADER_BYTES:
            # Closing with unread bytes still buffered in the kernel may send
            # TCP RST before the client reads 431 (RFC 2525 §2.17); acceptable
            # for oversized/adversarial local requests.
            raise ProxyAuthError(
                "HTTP CONNECT header exceeds maximum size",
                response=_HTTP_431_RESPONSE,
                code="too_large",
            )


def _parse_connect_request(raw_headers, expected_target, expected_proxy_auth):
    """Validate an HTTP/1.x ``CONNECT`` header block and ``Proxy-Authorization``."""
    try:
        header_text = raw_headers.decode("ascii")
    except UnicodeDecodeError as exc:
        raise ProxyAuthError(
            "non-ASCII bytes in HTTP CONNECT request",
            response=_HTTP_400_RESPONSE,
            code="non_ascii",
        ) from exc

    lines = header_text.split("\r\n")
    if not lines or any("\r" in line or "\n" in line for line in lines):
        raise ProxyAuthError(
            "malformed HTTP CONNECT request",
            response=_HTTP_400_RESPONSE,
            code="malformed",
        )

    parts = lines[0].split(" ")
    if len(parts) != 3:
        raise ProxyAuthError(
            "malformed HTTP CONNECT request line",
            response=_HTTP_400_RESPONSE,
            code="malformed",
        )
    method, target, version = parts
    if method != "CONNECT":
        raise ProxyAuthError(
            "HTTP method must be CONNECT",
            response=_HTTP_405_RESPONSE,
            code="bad_method",
        )
    if target != expected_target:
        raise ProxyAuthError(
            "invalid HTTP CONNECT target",
            response=_HTTP_400_RESPONSE,
            code="bad_target",
        )
    if version not in ("HTTP/1.0", "HTTP/1.1"):
        raise ProxyAuthError(
            "invalid HTTP CONNECT version",
            response=_HTTP_400_RESPONSE,
            code="bad_version",
        )

    auth_value = None
    for line in lines[1:]:
        name, sep, value = line.partition(":")
        if (
            not sep
            or not _HTTP_TOKEN_RE.match(name)
            or not _HTTP_FIELD_VALUE_RE.match(value)
        ):
            raise ProxyAuthError(
                "malformed HTTP header",
                response=_HTTP_400_RESPONSE,
                code="malformed",
            )
        if name.lower() == "proxy-authorization":
            if auth_value is not None:
                raise ProxyAuthError(
                    "duplicate Proxy-Authorization header",
                    response=_HTTP_407_RESPONSE,
                    code="duplicate_auth",
                )
            auth_value = value.strip(" \t")

    if auth_value is None or not hmac.compare_digest(
        auth_value.encode("ascii"), expected_proxy_auth.encode("ascii")
    ):
        raise ProxyAuthError(
            "missing or invalid Proxy-Authorization",
            response=_HTTP_407_RESPONSE,
            code="bad_auth",
        )


def authenticate_connect_handshake(
    conn,
    expected_proxy_auth,
    expected_target=_HTTP_CONNECT_TARGET,
    timeout_s=_HTTP_CONNECT_TIMEOUT_S,
):
    """Validate an HTTP ``CONNECT`` request with ``Proxy-Authorization``.

    Reads one bounded HTTP/1.x ``CONNECT`` header block from ``conn`` within
    ``timeout_s`` seconds and verifies the ``Proxy-Authorization`` header using
    constant-time comparison before any upstream tunnel is opened. On failure,
    attempts to send an appropriate HTTP 4xx response and raises
    :class:`ProxyAuthError`.

    Returns:
        Any pipelined bytes that arrived immediately after ``\\r\\n\\r\\n``
        (normally empty for gRPC's ``HttpConnectClientHandshaker``).
    """
    if (
        not isinstance(expected_proxy_auth, str)
        or not expected_proxy_auth
        or not expected_proxy_auth.isascii()
    ):
        raise ValueError("expected_proxy_auth must be a non-empty ASCII string")

    try:
        raw_headers, leftover = _read_connect_headers(conn, timeout_s)
        _parse_connect_request(
            raw_headers, expected_target, expected_proxy_auth
        )
    except ProxyAuthError as exc:
        if exc.response is not None:
            _try_send_http_response(conn, exc.response)
        raise

    return leftover


def forward_connection(
    conn_number,
    conn,
    addr,
    target_host,
    recorder=NOOP_RECORDER,
    accepted_ns=None,
    proxy_instance=None,
    on_backend_open=None,
    on_backend_close=None,
    *,
    expected_proxy_auth,
    on_handshake_done=None,
):
    """Authenticate `conn`, open a bridge to `target_host`, and forward bytes.

    Requires a valid HTTP ``CONNECT`` handshake carrying
    ``expected_proxy_auth`` before acquiring Google Application Default
    Credentials or opening the upstream WebSocket bridge. Both the incoming
    connection (`conn`) and the outgoing bridge are closed when this method
    terminates.

    This method should be run inside a daemon thread so that it will not
    block program termination.

    Args:
        conn_number: Sequence number of this connection within the proxy.
        conn: The accepted client socket.
        addr: The client address (for logging).
        target_host: The backend host to connect to.
        recorder: Instrumentation recorder. A ``proxy.connection`` span
            covers this call (its children: ``proxy.auth`` and
            ``proxy.ws_connect``) and carries the traffic counters.
        accepted_ns: ``(perf_counter_ns, time_ns)`` of the accept, so the
            span starts when the client connected rather than when this
            thread got scheduled.
        proxy_instance: Optional :class:`ManagedSparkSessionProxy` whose
            waiting result-stream consumers arm the backend socket's
            silence cut.
        on_backend_open: Optional callback invoked with the backend
            :class:`bridged_socket` once the WebSocket bridge is connected.
            If it raises, the connection is abandoned.
        on_backend_close: Optional callback invoked with the backend
            :class:`bridged_socket` when forwarding finishes.
        expected_proxy_auth: Required ``Proxy-Authorization`` header value
            (for example ``"Basic ..."``) that incoming connections must
            present in their HTTP ``CONNECT`` handshake.
        on_handshake_done: Optional zero-arg callback invoked once the
            authentication handshake finishes (whether it succeeds or fails).
    """
    waiting_since = (
        proxy_instance.waiting_since if proxy_instance is not None else None
    )
    with conn:
        if not isinstance(expected_proxy_auth, str) or not expected_proxy_auth:
            raise ValueError("expected_proxy_auth must be a non-empty string")
        if accepted_ns is None:
            span = recorder.start_span("proxy.connection", conn=conn_number)
        else:
            span = recorder.start_span_at(
                "proxy.connection", *accepted_ns, conn=conn_number
            )
        with span:
            try:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            try:
                with recorder.span("proxy.auth", conn=conn_number):
                    leftover = authenticate_connect_handshake(
                        conn, expected_proxy_auth
                    )
            except ProxyAuthError as exc:
                if recorder.enabled:
                    recorder.event(
                        "proxy.auth_failed",
                        conn=conn_number,
                        reason=exc.code or _short_message(exc),
                    )
                raise
            finally:
                if on_handshake_done is not None:
                    on_handshake_done()
            try:
                ws_cm = connect_tcp_bridge(target_host, recorder, conn_number)
            except _WebSocketHttpError as exc:
                if not _try_send_grpc_http2_error(conn, leftover, exc):
                    _try_send_http_response(conn, _HTTP_502_RESPONSE)
                raise
            except Exception:
                _try_send_http_response(conn, _HTTP_502_RESPONSE)
                raise
            with ws_cm as websocket_conn:
                backend_socket = bridged_socket(
                    websocket_conn, waiting_since=waiting_since
                )
                if on_backend_open is not None:
                    on_backend_open(backend_socket)
                try:
                    # Set a timeout on how long we will allow send/recv calls to block
                    #
                    # The code that reads and writes to this connection will retry
                    # on timeouts, so this is a safe change.
                    conn.settimeout(SOCKET_TIMEOUT_S)
                    conn.sendall(_HTTP_200_RESPONSE)
                    client_socket = (
                        _PrefixedSocket(conn, leftover) if leftover else conn
                    )
                    connect_sockets(
                        conn_number,
                        client_socket,
                        backend_socket,
                        span if recorder.enabled else None,
                        recorder,
                    )
                finally:
                    if on_backend_close is not None:
                        on_backend_close(backend_socket)


# Total time ManagedSparkSessionProxy.stop() waits for its threads to exit.
_STOP_JOIN_TIMEOUT_S = 5.0


class ManagedSparkSessionProxy(object):
    """An authenticated local TCP proxy for Dataproc Serverless Sessions.

    Spark Connect clients connect to this proxy on ``127.0.0.1`` using gRPC's
    HTTP ``CONNECT`` handshaker with a per-proxy 256-bit secret in
    ``Proxy-Authorization`` (see :meth:`grpc_channel_options`), then speak
    plaintext ``h2c`` once ``200 Connection Established`` is returned. This
    proxy adds TLS and Google Application Default Credentials authentication
    by tunneling those connections over ``wss://`` to the backend server.
    """

    def __init__(self, port, target_host, recorder=None):
        self._port = port
        self._target_host = target_host
        self._recorder = recorder if recorder is not None else NOOP_RECORDER
        self._auth_token = secrets.token_urlsafe(32)
        self._expected_proxy_auth = _make_proxy_auth_header(self._auth_token)
        self._started = False
        self._killed = False
        self._conn_number = 0
        # Consumers waiting in next() on a reattachable result stream,
        # registered by core's _GuardedStream via begin_wait()/end_wait():
        # token -> time.monotonic() when the wait started. Backend sockets
        # read the oldest through waiting_since() to arm the silence cut.
        self._waits = {}
        self._waits_lock = threading.Lock()
        self._frontend_socket = None
        self._accept_thread = None
        self._start_error = None
        # Guards _killed transitions, the three sets below, and warning
        # throttling flags so stop() sees every socket and thread registered
        # before it ran, and anything registering afterwards sees _killed.
        self._conn_lock = threading.Lock()
        self._active_client_sockets = set()
        self._active_backend_sockets = set()
        self._conn_threads = set()
        # Bounds concurrent pending HTTP CONNECT handshakes so an unauthenticated
        # local flood cannot exhaust file descriptors or OS threads.
        self._handshake_slots = threading.BoundedSemaphore(
            _MAX_CONCURRENT_HANDSHAKES
        )
        # Whether a failed connection was logged at WARNING since the last
        # successful one.
        self._conn_failure_logged = False
        # Whether an unauthenticated connection rejection was logged at WARNING.
        self._auth_reject_logged = False

    @property
    def port(self):
        """The local port the proxy is listening on"""
        return self._port

    @property
    def proxy_authorization(self):
        """The ``Proxy-Authorization`` header value required by this proxy."""
        return self._expected_proxy_auth

    def grpc_channel_options(self):
        """Return gRPC channel options that authenticate against this proxy.

        Explicitly disables ambient ``http_proxy``/``no_proxy``/
        ``GRPC_ADDRESS_HTTP_PROXY`` mapping so gRPC always connects directly
        to ``127.0.0.1:<port>`` and runs its ``HttpConnectClientHandshaker``
        with this proxy's per-instance ``Proxy-Authorization`` header.

        Note: enabling verbose gRPC C-core channel tracing (for example
        ``GRPC_TRACE=subchannel`` with ``GRPC_VERBOSITY=debug``) may print
        channel args including ``grpc.http_connect_headers`` (this ephemeral
        per-session secret).
        """
        return [
            ("grpc.enable_http_proxy", 0),
            ("grpc.address_http_proxy_enabled_addresses", ""),
            ("grpc.http_connect_server", _HTTP_CONNECT_TARGET),
            (
                "grpc.http_connect_headers",
                f"Proxy-Authorization:{self._expected_proxy_auth}",
            ),
        ]

    def begin_wait(self):
        """Register a consumer starting to wait; returns a token for end_wait."""
        token = object()
        with self._waits_lock:
            self._waits[token] = time.monotonic()
        return token

    def end_wait(self, token):
        """Unregister a wait that begin_wait() started."""
        with self._waits_lock:
            self._waits.pop(token, None)

    def waiting_since(self):
        """When the longest current wait started, or None if nobody waits."""
        with self._waits_lock:
            return min(self._waits.values(), default=None)

    def start(self, daemon=True):
        """Start the proxy.

        By the time this method returns the proxy has already started listening
        on its local port will accept incoming connections.
        """
        if self._started:
            raise Exception("Managed Spark session proxy already started")
        self._started = True
        self._start_error = None
        with self._recorder.span("proxy.start") as span:
            s = threading.Semaphore(value=0)
            t = threading.Thread(target=self._run, args=[s], daemon=daemon)
            self._accept_thread = t
            t.start()
            s.acquire()
            if self._start_error is not None:
                t.join(timeout=1.0)
                raise self._start_error
            span.set(port=self._port)

    def _register_backend_socket(self, backend_socket):
        with self._conn_lock:
            if not self._killed:
                self._active_backend_sockets.add(backend_socket)
                self._conn_failure_logged = False
                return
        # stop() ran while this thread was still connecting.
        backend_socket.close_abrupt()
        raise ConnectionAbortedError("proxy stopped")

    def _unregister_backend_socket(self, backend_socket):
        with self._conn_lock:
            self._active_backend_sockets.discard(backend_socket)

    def _log_auth_rejection(self, conn_number, addr, detail):
        with self._conn_lock:
            already_logged = self._auth_reject_logged
            self._auth_reject_logged = True
        level = logging.DEBUG if already_logged else logging.WARNING
        logger.log(
            level,
            "Rejected unauthenticated proxy connection %s from %s: %s",
            conn_number,
            addr,
            detail,
        )

    def _handle_connection(
        self,
        conn_number,
        conn,
        addr,
        accepted_ns,
        *,
        handshake_slot_acquired=False,
    ):
        slot_released = not handshake_slot_acquired

        def release_handshake_slot():
            nonlocal slot_released
            if not slot_released:
                slot_released = True
                self._handshake_slots.release()

        try:
            forward_connection(
                conn_number,
                conn,
                addr,
                self._target_host,
                self._recorder,
                accepted_ns,
                proxy_instance=self,
                on_backend_open=self._register_backend_socket,
                on_backend_close=self._unregister_backend_socket,
                expected_proxy_auth=self._expected_proxy_auth,
                on_handshake_done=release_handshake_slot,
            )
        except ProxyAuthError as exc:
            if not self._killed:
                self._log_auth_rejection(conn_number, addr, exc)
        except _WebSocketHttpError as exc:
            if not self._killed:
                logger.debug(
                    "Proxy connection %s surfaced upstream HTTP %s error",
                    conn_number,
                    exc.status_code,
                )
        except Exception:
            if not self._killed:
                # gRPC reconnects quickly, so an outage (e.g. a backend 503)
                # fails one connection after another: warn once, until a
                # connection succeeds again.
                with self._conn_lock:
                    already_logged = self._conn_failure_logged
                    self._conn_failure_logged = True
                level = logging.DEBUG if already_logged else logging.WARNING
                logger.log(
                    level,
                    "Proxy connection %s failed",
                    conn_number,
                    exc_info=True,
                )
        finally:
            release_handshake_slot()
            # forward_connection closes conn itself once it enters
            # `with conn`; this covers a failure before that point.
            _shutdown_and_close(conn)
            with self._conn_lock:
                self._active_client_sockets.discard(conn)
                self._conn_threads.discard(threading.current_thread())

    def _run(self, s):
        try:
            frontend_socket = socket.create_server(("127.0.0.1", self._port))
        except BaseException as exc:
            self._start_error = exc
            s.release()
            return
        with frontend_socket:
            try:
                if self._port == 0:
                    self._port = frontend_socket.getsockname()[1]
                self._frontend_socket = frontend_socket
            except BaseException as exc:
                self._start_error = exc
                s.release()
                return
            s.release()
            while not self._killed:
                try:
                    conn, addr = frontend_socket.accept()
                except OSError as exc:
                    if self._killed:
                        break
                    if exc.errno in _TRANSIENT_ACCEPT_ERRNOS:
                        logger.debug(
                            "Transient accept error on local proxy",
                            exc_info=True,
                        )
                        time.sleep(0.05)
                        continue
                    raise
                if not self._handshake_slots.acquire(blocking=False):
                    if self._recorder.enabled:
                        self._recorder.event(
                            "proxy.auth_failed",
                            conn=None,
                            reason="handshake_limit",
                        )
                    if not self._killed:
                        self._log_auth_rejection(
                            None, addr, "too many concurrent handshakes"
                        )
                    _shutdown_and_close(conn)
                    continue
                accepted_ns = None
                if self._recorder.enabled:
                    accepted_ns = (time.perf_counter_ns(), time.time_ns())
                logger.debug(f"Accepted a connection from {addr}...")
                self._conn_number += 1
                t = threading.Thread(
                    target=self._handle_connection,
                    args=[self._conn_number, conn, addr, accepted_ns],
                    kwargs={"handshake_slot_acquired": True},
                    daemon=True,
                )
                with self._conn_lock:
                    if self._killed:
                        self._handshake_slots.release()
                        _shutdown_and_close(conn)
                        break
                    self._active_client_sockets.add(conn)
                    self._conn_threads.add(t)
                try:
                    t.start()
                except RuntimeError:
                    self._handshake_slots.release()
                    with self._conn_lock:
                        self._active_client_sockets.discard(conn)
                        self._conn_threads.discard(t)
                    _shutdown_and_close(conn)
                    logger.debug(
                        "Failed to start proxy connection thread",
                        exc_info=True,
                    )
                    continue

    def stop(self):
        """Stop the proxy, close its sockets and wait for its threads.

        The threads get one shared deadline of ``_STOP_JOIN_TIMEOUT_S``. A
        connection still opening its WebSocket can't be interrupted; it is
        abandoned as soon as the WebSocket connects.
        """
        with self._conn_lock:
            self._killed = True
            client_sockets = list(self._active_client_sockets)
            backend_sockets = list(self._active_backend_sockets)
            threads = [self._accept_thread, *self._conn_threads]
            self._active_client_sockets.clear()
            self._active_backend_sockets.clear()

        if self._frontend_socket is not None:
            _shutdown_and_close(self._frontend_socket)
        _shutdown_and_close(*client_sockets)
        for backend_socket in backend_sockets:
            backend_socket.close_abrupt()

        current = threading.current_thread()
        deadline = time.monotonic() + _STOP_JOIN_TIMEOUT_S
        for t in threads:
            if t is not None and t is not current:
                try:
                    t.join(timeout=max(0.0, deadline - time.monotonic()))
                except RuntimeError:
                    pass


@contextlib.contextmanager
def managed_spark_session_proxy(port, target_host):
    """Context manager for creating a Managed Spark session proxy.

    Usage:
        with managed_spark_session_proxy(0, backend_hostname) as p:
           local_port = p.port
           options = p.grpc_channel_options()
           ...

    Args:
        port: The local port to listen on. Use `0` to pick a free port.
        target_host: The backend to proxy connections to.

    Returns:
        A context manager wrapping a ManagedSparkSessionProxy instance.
    """
    proxy = ManagedSparkSessionProxy(port, target_host)
    try:
        proxy.start(daemon=False)
        yield proxy
    finally:
        proxy.stop()
