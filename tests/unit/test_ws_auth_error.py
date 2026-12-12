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
"""Tests for surfacing WebSocket HTTP auth errors over HTTP/2 gRPC."""

import base64
from concurrent import futures
import errno
import logging
import pickle
import socket
import struct
import threading
import time
from unittest import mock
import uuid

from google.api_core.exceptions import ServiceUnavailable
from google.auth.exceptions import RefreshError
from google.rpc import status_pb2
import grpc
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import proto
from pyspark.sql.connect.proto import base_pb2_grpc
from pyspark.sql.connect.session import SparkSession as ConnectSparkSession
import pytest
from websockets.datastructures import Headers
import websockets.exceptions
from websockets.http11 import Response as WsResponse
import websockets.sync.client as websocketclient
import websockets.sync.server as websocketserver

from google.cloud.managed_spark_connect import ManagedSparkSession
from google.cloud.managed_spark_connect import session as session_mod
from google.cloud.managed_spark_connect.client import _h2_error, core, proxy
from google.cloud.managed_spark_connect.exceptions import (
    ManagedSparkConnectException,
    SessionAuthError,
    SessionNotActiveError,
)

from .conftest import session_response


def _make_ws_invalid_status(
    status_code: int,
    body: bytes = b"",
    content_type: str = "text/plain; charset=utf-8",
):
    headers = Headers()
    if content_type:
        headers["Content-Type"] = content_type
    resp = WsResponse(status_code, "Error", headers, body)
    return websockets.exceptions.InvalidStatus(resp)


class _FakeRpcError(grpc.RpcError):

    def __init__(self, status_code, detail_text):
        self._code = status_code
        self._detail = detail_text
        super().__init__(detail_text)

    def code(self):
        return self._code

    def details(self):
        return self._detail


# --------------------------------------------------------------------------
# 1. SessionAuthError exception behavior
# --------------------------------------------------------------------------


def test_session_auth_error_inheritance_render_and_pickle():
    url = "https://accounts.google.com/o/oauth2/v2/auth?client_id=abc"
    msg = f"Authentication required. Sign in at {url}"
    err = SessionAuthError(msg)

    assert isinstance(err, ManagedSparkConnectException)
    assert isinstance(err, RuntimeError)
    assert str(err) == msg
    assert err._render_traceback_() == [msg]

    restored = pickle.loads(pickle.dumps(err))
    assert type(restored) is SessionAuthError
    assert str(restored) == msg


# --------------------------------------------------------------------------
# 2. Body extraction, sanitization, ReDoS protection, HPACK & protobuf
# --------------------------------------------------------------------------


def test_extract_ws_error_body_sanitizes_and_rejects_html_binary_and_empty():
    oauth_url = (
        "Please sign in: https://accounts.google.com/o/oauth2/v2/auth"
        "?client_id=123&scope=openid%20email&state=xyz"
    )
    raw = f"  \x00{oauth_url}\x1b[31m\u0080\u009b[1m\r\n".encode("utf-8")
    exc = _make_ws_invalid_status(401, raw)
    assert proxy._extract_ws_error_body(exc) == f"{oauth_url}[31m[1m"

    # UTF-8 BOM on plain text and omitted Content-Type are accepted.
    bom_plain = _make_ws_invalid_status(401, b"\xef\xbb\xbfSign in here")
    assert proxy._extract_ws_error_body(bom_plain) == "Sign in here"
    no_ct = _make_ws_invalid_status(401, b"Sign in here", content_type="")
    assert proxy._extract_ws_error_body(no_ct) == "Sign in here"

    assert (
        proxy._extract_ws_error_body(_make_ws_invalid_status(401, b"")) is None
    )
    ws_empty = _make_ws_invalid_status(401, b"   \r\n\x00")
    assert proxy._extract_ws_error_body(ws_empty) is None

    # Markup bodies mislabeled as text/plain (including fragments and BOM).
    html_bodies = [
        b"<!DOCTYPE html><html><body>502 Bad Gateway</body></html>",
        b"<!-- proxy --><html><head></head><body>Login</body></html>",
        b"\xef\xbb\xbf<!DOCTYPE html><html><body>BOM HTML</body></html>",
        (
            b'\xef\xbb\xbf<?xml version="1.0" encoding="utf-8"?>'
            b"<!-- note --><html><body>XHTML</body></html>"
        ),
        b"<div>Access denied</div>",
        b"<h1>401 Unauthorized</h1>",
    ]
    for html_body in html_bodies:
        assert (
            proxy._extract_ws_error_body(
                _make_ws_invalid_status(401, html_body, "text/plain")
            )
            is None
        )

    for rejected_ct in (
        "text/html; charset=utf-8",
        "application/xhtml+xml",
        "application/json",
        "application/xml",
        "text/xml",
        "text/javascript",
        "application/pdf",
        "application/octet-stream",
        "image/png",
        "audio/mpeg",
        "video/mp4",
        "font/woff2",
    ):
        assert (
            proxy._extract_ws_error_body(
                _make_ws_invalid_status(
                    401,
                    b"Plain text but rejected content-type",
                    content_type=rejected_ct,
                )
            )
            is None
        )


def test_extract_ws_error_body_markup_fast_reject_and_size_capped():
    # Repeated HTML comments start with '<' and are rejected in O(1) time.
    comment_payload = ("<!---->" * 30 + "x").encode("ascii")
    t0 = time.monotonic()
    extracted = proxy._extract_ws_error_body(
        _make_ws_invalid_status(401, comment_payload, "text/plain")
    )
    elapsed = time.monotonic() - t0
    assert extracted is None
    assert elapsed < 0.5

    # Huge bodies are capped upfront at _WS_ERROR_BODY_MAX_BYTES.
    huge_bytes = b"A" * (proxy._WS_ERROR_BODY_MAX_BYTES * 4)
    extracted_huge = proxy._extract_ws_error_body(
        _make_ws_invalid_status(401, huge_bytes, "text/plain")
    )
    assert extracted_huge is not None
    assert len(extracted_huge) == proxy._WS_ERROR_BODY_MAX_BYTES


def test_grpc_status_details_bin_and_hpack_cap_multibyte_utf8():
    msg = "Sign in required 🔐認証: https://accounts.google.com/auth?k=v"
    encoded = _h2_error._encode_grpc_status_details_bin(16, msg)
    assert not encoded.endswith(b"=")
    pad = b"=" * ((-len(encoded)) % 4)
    parsed = status_pb2.Status()
    parsed.ParseFromString(base64.b64decode(encoded + pad))
    assert parsed.code == 16
    assert parsed.message == msg

    # >20 KiB multi-byte UTF-8 expands heavily under percent-encoding.
    huge = "🔐認証エラー " * 2000
    assert len(huge.encode("utf-8")) > 16384
    block = _h2_error._build_grpc_error_hpack_block(16, huge)
    assert len(block) <= _h2_error._H2_ERROR_HPACK_MAX_BYTES
    assert len(block) <= 7168
    assert b"..." in block


def test_should_check_liveness_skips_auth_errors_without_status_details():
    for status in (
        grpc.StatusCode.UNAUTHENTICATED,
        grpc.StatusCode.PERMISSION_DENIED,
    ):
        err = _FakeRpcError(status, "auth required")
        assert core._should_check_liveness_on_error(err) is False


# --------------------------------------------------------------------------
# 3. Single stale-ADC refresh, concurrency race & non-masking on RefreshError
# --------------------------------------------------------------------------


def test_connect_tcp_bridge_401_refreshes_stale_adc_once_and_succeeds(
    monkeypatch,
):
    proxy.clear_credentials_cache()
    try:
        tokens = iter(["stale-token", "fresh-token"])

        class _Creds:

            def __init__(self, tok):
                self.valid = True
                self.token = tok

            def refresh(self, _req):
                self.token = next(tokens)

        first_creds = _Creds(next(tokens))
        monkeypatch.setattr(
            proxy.googleauth, "default", lambda scopes=None: (first_creds, "p")
        )

        seen_headers = []
        fake_ws = mock.MagicMock()

        def fake_connect(uri, **kwargs):
            seen_headers.append(kwargs["additional_headers"]["Authorization"])
            if len(seen_headers) == 1:
                raise _make_ws_invalid_status(401, b"Invalid token")
            return fake_ws

        monkeypatch.setattr(proxy.websocketclient, "connect", fake_connect)

        ws = proxy.connect_tcp_bridge("backend.example.com")
        assert ws is fake_ws
        assert seen_headers == ["Bearer stale-token", "Bearer fresh-token"]
    finally:
        proxy.clear_credentials_cache()


def test_connect_tcp_bridge_401_concurrent_threads_refresh_only_once(
    monkeypatch,
):
    proxy.clear_credentials_cache()
    try:
        refresh_calls = []

        class _SharedCreds:

            def __init__(self):
                self.valid = True
                self.token = "stale-token"

            def refresh(self, _req):
                refresh_calls.append(self.token)
                time.sleep(0.05)
                self.token = "fresh-token"

        shared_creds = _SharedCreds()
        monkeypatch.setattr(
            proxy.googleauth,
            "default",
            lambda scopes=None: (shared_creds, "p"),
        )

        barrier = threading.Barrier(2)
        seen_by_thread = []
        lock = threading.Lock()

        def fake_connect(uri, **kwargs):
            auth = kwargs["additional_headers"]["Authorization"]
            with lock:
                seen_by_thread.append(auth)
            if auth == "Bearer stale-token":
                # Synchronize both threads so they hit 401 concurrently.
                barrier.wait(timeout=3.0)
                raise _make_ws_invalid_status(401, b"Token expired")
            return f"ws-{auth}"

        monkeypatch.setattr(proxy.websocketclient, "connect", fake_connect)

        with futures.ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(proxy.connect_tcp_bridge, "backend.example.com")
            f2 = pool.submit(proxy.connect_tcp_bridge, "backend.example.com")
            assert f1.result(timeout=5.0) == "ws-Bearer fresh-token"
            assert f2.result(timeout=5.0) == "ws-Bearer fresh-token"

        # Both threads retried with the refreshed token, but refresh ran once.
        assert refresh_calls == ["stale-token"]
        assert seen_by_thread.count("Bearer stale-token") == 2
        assert seen_by_thread.count("Bearer fresh-token") == 2
    finally:
        proxy.clear_credentials_cache()


def test_connect_tcp_bridge_401_retries_when_token_refreshed_in_flight(
    monkeypatch,
):
    """In-place refresh during an in-flight 401 still retries with new token."""
    proxy.clear_credentials_cache()
    try:
        refresh_count = 0

        class _InFlightCreds:

            def __init__(self):
                self.valid = True
                self.token = "stale-token"

            def refresh(self, _req):
                nonlocal refresh_count
                refresh_count += 1
                self.token = "unexpected-second-refresh"

        creds = _InFlightCreds()
        monkeypatch.setattr(
            proxy.googleauth, "default", lambda scopes=None: (creds, "p")
        )

        seen_headers = []
        fake_ws = mock.MagicMock()

        def fake_connect(uri, **kwargs):
            auth = kwargs["additional_headers"]["Authorization"]
            seen_headers.append(auth)
            if auth == "Bearer stale-token":
                # Another thread refreshed creds.token in place while this
                # WebSocket handshake was in flight.
                creds.token = "fresh-token"
                raise _make_ws_invalid_status(401, b"Token expired")
            return fake_ws

        monkeypatch.setattr(proxy.websocketclient, "connect", fake_connect)

        ws = proxy.connect_tcp_bridge("backend.example.com")
        assert ws is fake_ws
        assert seen_headers == ["Bearer stale-token", "Bearer fresh-token"]
        assert refresh_count == 0
    finally:
        proxy.clear_credentials_cache()


def test_connect_tcp_bridge_401_refresh_error_does_not_mask_oauth_url(
    monkeypatch,
):
    proxy.clear_credentials_cache()
    try:
        oauth_msg = (
            "Visit https://accounts.google.com/o/oauth2/v2/auth?client_id=cid "
            "to authorize access."
        )

        class _FailingRefreshCreds:

            def __init__(self):
                self.valid = True
                self.token = "tok-1"

            def refresh(self, _req):
                raise RefreshError("metadata server unavailable")

        creds = _FailingRefreshCreds()
        monkeypatch.setattr(
            proxy.googleauth, "default", lambda scopes=None: (creds, "p")
        )
        ws_connect = mock.Mock(
            side_effect=_make_ws_invalid_status(401, oauth_msg.encode())
        )
        monkeypatch.setattr(proxy.websocketclient, "connect", ws_connect)

        with pytest.raises(proxy._WebSocketHttpError) as exc_info:
            proxy.connect_tcp_bridge("backend.example.com")

        assert exc_info.value.status_code == 401
        assert exc_info.value.message == oauth_msg
        assert ws_connect.call_count == 1
        assert "tok-1" not in str(exc_info.value)
    finally:
        proxy.clear_credentials_cache()


def test_connect_tcp_bridge_401_same_token_does_not_retry_and_surfaces_body(
    monkeypatch,
):
    proxy.clear_credentials_cache()
    try:

        class _UnchangedCreds:

            def __init__(self):
                self.valid = True
                self.token = "same-token"

            def refresh(self, _req):
                # Token did not change (3LO egress rejected consent, not ADC).
                self.token = "same-token"

        monkeypatch.setattr(
            proxy.googleauth,
            "default",
            lambda scopes=None: (_UnchangedCreds(), "p"),
        )
        ws_connect = mock.Mock(
            side_effect=_make_ws_invalid_status(
                401, b"Sign in at https://signin.example/auth"
            )
        )
        monkeypatch.setattr(proxy.websocketclient, "connect", ws_connect)

        with pytest.raises(proxy._WebSocketHttpError) as exc_info:
            proxy.connect_tcp_bridge("backend.example.com")

        assert exc_info.value.status_code == 401
        assert "https://signin.example/auth" in exc_info.value.message
        assert ws_connect.call_count == 1
    finally:
        proxy.clear_credentials_cache()


def test_connect_tcp_bridge_401_retries_at_most_once_when_new_token_also_401(
    monkeypatch,
):
    proxy.clear_credentials_cache()
    try:
        tokens = iter(["tok-1", "tok-2"])

        class _RotatingCreds:

            def __init__(self, tok):
                self.valid = True
                self.token = tok

            def refresh(self, _req):
                self.token = next(tokens)

        creds = _RotatingCreds(next(tokens))
        monkeypatch.setattr(
            proxy.googleauth, "default", lambda scopes=None: (creds, "p")
        )
        ws_connect = mock.Mock(
            side_effect=[
                _make_ws_invalid_status(401, b"first 401"),
                _make_ws_invalid_status(401, b"second 401 sign-in URL"),
            ]
        )
        monkeypatch.setattr(proxy.websocketclient, "connect", ws_connect)

        with pytest.raises(proxy._WebSocketHttpError) as exc_info:
            proxy.connect_tcp_bridge("backend.example.com")

        assert ws_connect.call_count == 2
        assert exc_info.value.status_code == 401
        assert exc_info.value.message == "second 401 sign-in URL"
    finally:
        proxy.clear_credentials_cache()


# --------------------------------------------------------------------------
# 4. Pipelined CONNECT + HTTP/2 framing & malformed frame validation
# --------------------------------------------------------------------------


def _parse_h2_frames(frames_bytes: bytes):
    frames = []
    pos = 0
    while pos + 9 <= len(frames_bytes):
        b0, b1, b2, ftype, flags, raw_sid = struct.unpack(
            "!BBBBBI", frames_bytes[pos : pos + 9]
        )
        length = (b0 << 16) | (b1 << 8) | b2
        payload = frames_bytes[pos + 9 : pos + 9 + length]
        frames.append((ftype, flags, raw_sid & 0x7FFFFFFF, payload))
        pos += 9 + length
    return frames


def test_forward_connection_handles_pipelined_http2_preface_and_continuation():
    client_sock, server_sock = socket.socketpair()
    auth_header = proxy._make_proxy_auth_header("secret-token")

    # Pipeline CONNECT + HTTP/2 preface + SETTINGS + split HEADERS/CONTINUATION.
    connect_req = (
        f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
        f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
        f"Proxy-Authorization: {auth_header}\r\n"
        "\r\n"
    ).encode("ascii")
    h2_payload = (
        _h2_error._H2_CLIENT_PREFACE
        + _h2_error._h2_frame(_h2_error._H2_FRAME_SETTINGS, 0x00, 0, b"")
        + _h2_error._h2_frame(_h2_error._H2_FRAME_HEADERS, 0x00, 1, b"\x82")
        + _h2_error._h2_frame(
            _h2_error._H2_FRAME_CONTINUATION,
            _h2_error._H2_FLAG_END_HEADERS,
            1,
            b"\x86",
        )
    )

    err = proxy._WebSocketHttpError(401, "Sign in https://auth.example/consent")
    t = threading.Thread(
        target=lambda: _run_forward_expecting_ws_err(
            server_sock, auth_header, err
        ),
        daemon=True,
    )
    t.start()
    try:
        client_sock.sendall(connect_req + h2_payload)
        client_sock.settimeout(3.0)
        received = bytearray()
        while True:
            chunk = client_sock.recv(65536)
            if not chunk:
                break
            received.extend(chunk)
    finally:
        client_sock.close()
        t.join(timeout=3.0)

    assert received.startswith(proxy._HTTP_200_RESPONSE)
    frames = _parse_h2_frames(bytes(received[len(proxy._HTTP_200_RESPONSE) :]))

    header_frames = [f for f in frames if f[0] == _h2_error._H2_FRAME_HEADERS]
    goaway_frames = [f for f in frames if f[0] == _h2_error._H2_FRAME_GOAWAY]
    assert len(header_frames) == 1
    assert header_frames[0][1] == (
        _h2_error._H2_FLAG_END_STREAM | _h2_error._H2_FLAG_END_HEADERS
    )
    assert header_frames[0][2] == 1
    assert b"https://auth.example/consent" in header_frames[0][3]
    assert len(goaway_frames) == 1
    last_sid, err_code = struct.unpack("!II", goaway_frames[0][3])
    assert last_sid == 1
    assert err_code == 0


def _run_forward_expecting_ws_err(server_sock, auth_header, err):
    with mock.patch.object(proxy, "connect_tcp_bridge", side_effect=err):
        with pytest.raises(proxy._WebSocketHttpError):
            proxy.forward_connection(
                1,
                server_sock,
                ("127.0.0.1", 12345),
                "backend.example.com",
                expected_proxy_auth=auth_header,
            )


@pytest.mark.parametrize(
    "case_name,client_bytes",
    [
        ("bad_preface", b"NOT AN HTTP/2 PREFACE AT ALL!!"),
        (
            "oversized_frame",
            _h2_error._H2_CLIENT_PREFACE
            + struct.pack(
                "!BBBBBI",
                0x02,
                0x00,
                0x00,
                _h2_error._H2_FRAME_HEADERS,
                _h2_error._H2_FLAG_END_HEADERS,
                1,
            ),
        ),
        (
            "even_stream_id",
            _h2_error._H2_CLIENT_PREFACE
            + _h2_error._h2_frame(
                _h2_error._H2_FRAME_HEADERS,
                _h2_error._H2_FLAG_END_HEADERS,
                2,
                b"\x82",
            ),
        ),
        (
            "zero_stream_id",
            _h2_error._H2_CLIENT_PREFACE
            + _h2_error._h2_frame(
                _h2_error._H2_FRAME_HEADERS,
                _h2_error._H2_FLAG_END_HEADERS,
                0,
                b"\x82",
            ),
        ),
        (
            "wrong_continuation_stream_id",
            _h2_error._H2_CLIENT_PREFACE
            + _h2_error._h2_frame(_h2_error._H2_FRAME_HEADERS, 0x00, 1, b"\x82")
            + _h2_error._h2_frame(
                _h2_error._H2_FRAME_CONTINUATION,
                _h2_error._H2_FLAG_END_HEADERS,
                3,
                b"\x86",
            ),
        ),
    ],
)
def test_try_send_grpc_http2_error_rejects_malformed_client_frames(
    case_name, client_bytes
):
    client_sock, server_sock = socket.socketpair()
    result = {}

    def run_server():
        try:
            result["sent"] = _h2_error.try_send_grpc_http2_error(
                server_sock, 401, "Sign in required"
            )
        finally:
            server_sock.close()

    t = threading.Thread(target=run_server, daemon=True)
    t.start()
    try:
        try:
            client_sock.sendall(client_bytes)
        except (BrokenPipeError, ConnectionResetError):
            pass
        else:
            try:
                client_sock.shutdown(socket.SHUT_WR)
            except OSError as exc:
                if exc.errno != errno.ENOTCONN:
                    raise
        client_sock.settimeout(3.0)
        received = bytearray()
        while True:
            try:
                chunk = client_sock.recv(65536)
            except ConnectionResetError:
                break
            if not chunk:
                break
            received.extend(chunk)
    finally:
        client_sock.close()
        t.join(timeout=3.0)

    # 200 Connection Established was written, so caller must NOT write HTTP 502;
    # and no bogus HEADERS error frame is emitted for malformed input.
    assert result["sent"] is True
    if received:
        assert received.startswith(proxy._HTTP_200_RESPONSE)
        frames = _parse_h2_frames(
            bytes(received[len(proxy._HTTP_200_RESPONSE) :])
        )
        assert not [f for f in frames if f[0] == _h2_error._H2_FRAME_HEADERS]


def test_try_send_grpc_http2_error_timeout_and_unmapped_status(monkeypatch):
    # Unmapped statuses (e.g. 402, 502, 503) return False before writing 200.
    for unmapped in (402, 502, 503):
        fake_sock = mock.Mock()
        assert (
            _h2_error.try_send_grpc_http2_error(fake_sock, unmapped, "body")
            is False
        )
        fake_sock.sendall.assert_not_called()

    # Client stalling before sending HTTP/2 preface exits cleanly on timeout.
    monkeypatch.setattr(_h2_error, "_H2_ERROR_TIMEOUT_S", 0.15)
    client_sock, server_sock = socket.socketpair()
    try:
        t0 = time.monotonic()
        assert (
            _h2_error.try_send_grpc_http2_error(
                server_sock, 401, "Sign in required"
            )
            is True
        )
        assert time.monotonic() - t0 < 2.0
    finally:
        client_sock.close()
        server_sock.close()


@pytest.mark.parametrize(
    "send_valid_auth,bridge_error,expected_status,expected_level,expected_msg",
    [
        (
            True,
            _make_ws_invalid_status(503, b"no healthy upstream"),
            b"HTTP/1.1 502",
            logging.WARNING,
            "Proxy connection 1 failed",
        ),
        (
            True,
            proxy._WebSocketHttpError(401, "Sign in required"),
            b"HTTP/1.1 502",
            logging.DEBUG,
            "Proxy connection 1 surfaced upstream HTTP 401 error",
        ),
        (
            False,
            None,
            b"HTTP/1.1 407",
            logging.WARNING,
            "Rejected unauthenticated proxy connection 1",
        ),
    ],
)
def test_proxy_logs_error_when_stopped_immediately_on_response(
    caplog,
    send_valid_auth,
    bridge_error,
    expected_status,
    expected_level,
    expected_msg,
):
    """Pre-shutdown failure logs are emitted before the error response bytes."""
    real_send = proxy._try_send_http_response
    real_shutdown = proxy._shutdown_and_close
    stop_marked_killed = threading.Event()
    waited = []
    p = proxy.ManagedSparkSessionProxy(0, "backend.example.com")

    def pause_after_response(conn, payload):
        real_send(conn, payload)
        waited.append(stop_marked_killed.wait(timeout=5.0))

    def signal_killed(*socks):
        if p._killed:
            stop_marked_killed.set()
        real_shutdown(*socks)

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(
            proxy, "connect_tcp_bridge", side_effect=bridge_error
        ),
        mock.patch.object(
            proxy._h2_error, "try_send_grpc_http2_error", return_value=False
        ),
        mock.patch.object(
            proxy, "_try_send_http_response", side_effect=pause_after_response
        ),
        mock.patch.object(
            proxy, "_shutdown_and_close", side_effect=signal_killed
        ),
    ):
        p.start()
        try:
            auth_line = (
                f"Proxy-Authorization: {p.proxy_authorization}\r\n"
                if send_valid_auth
                else ""
            )
            with socket.create_connection(("127.0.0.1", p.port)) as client:
                client.settimeout(5.0)
                client.sendall(
                    (
                        f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
                        f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
                        f"{auth_line}\r\n"
                    ).encode("ascii")
                )
                assert client.recv(1024).startswith(expected_status)
        finally:
            p.stop()

    assert waited == [True]
    matches = [r for r in caplog.records if expected_msg in r.getMessage()]
    assert len(matches) == 1
    assert matches[0].levelno == expected_level
    if expected_msg == "Proxy connection 1 failed":
        assert matches[0].exc_info is not None


def test_proxy_suppresses_failure_logs_after_stop(caplog):
    """Failures encountered after stop() stay suppressed without throttling."""
    p = proxy.ManagedSparkSessionProxy(0, "backend.example.com")
    p.stop()

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(
            proxy,
            "connect_tcp_bridge",
            side_effect=_make_ws_invalid_status(503, b"no healthy upstream"),
        ),
    ):
        client_sock, server_sock = socket.socketpair()
        with client_sock, server_sock:
            client_sock.sendall(
                (
                    f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
                    f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
                    f"Proxy-Authorization: {p.proxy_authorization}\r\n"
                    "\r\n"
                ).encode("ascii")
            )
            p._handle_connection(1, server_sock, ("127.0.0.1", 1), None)

        bad_client, bad_server = socket.socketpair()
        with bad_client, bad_server:
            bad_client.sendall(
                (
                    f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
                    f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
                    "\r\n"
                ).encode("ascii")
            )
            p._handle_connection(2, bad_server, ("127.0.0.1", 2), None)

    assert caplog.records == []
    assert p._conn_failure_logged is False
    assert p._auth_reject_logged is False


# --------------------------------------------------------------------------
# 5. Real grpcio + real websockets end-to-end tests
# --------------------------------------------------------------------------


class _EchoConfigService(base_pb2_grpc.SparkConnectServiceServicer):

    def Config(self, request, context):
        return proto.ConfigResponse(session_id=request.session_id)

    def AnalyzePlan(self, request, context):
        return proto.AnalyzePlanResponse(
            session_id=request.session_id,
            spark_version=proto.AnalyzePlanResponse.SparkVersion(
                version="4.0.2"
            ),
        )


class _ControllableWsBridge:
    """Real websockets server backed by a real grpc.server."""

    def __init__(self):
        self.reject_response = None  # tuple(status, body_bytes, content_type)
        self.grpc_server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=4)
        )
        base_pb2_grpc.add_SparkConnectServiceServicer_to_server(
            _EchoConfigService(), self.grpc_server
        )
        self.grpc_port = self.grpc_server.add_insecure_port("127.0.0.1:0")
        self.grpc_server.start()

        self.ws_server = websocketserver.serve(
            self._handle_ws,
            "127.0.0.1",
            0,
            process_request=self._process_request,
        )
        self.ws_port = self.ws_server.socket.getsockname()[1]
        self._ws_thread = threading.Thread(
            target=self.ws_server.serve_forever, daemon=True
        )
        self._ws_thread.start()

    def _process_request(self, _conn, _req):
        if self.reject_response is None:
            return None
        status, body, content_type = self.reject_response
        headers = Headers()
        if content_type:
            headers["Content-Type"] = content_type
        return WsResponse(status, "Error", headers, body)

    def _handle_ws(self, ws_conn):
        backend = socket.create_connection(("127.0.0.1", self.grpc_port))
        backend.settimeout(0.2)
        stop_ev = threading.Event()

        def ws_to_tcp():
            try:
                while not stop_ev.is_set():
                    try:
                        msg = ws_conn.recv(timeout=0.2)
                    except TimeoutError:
                        continue
                    backend.sendall(bytes.fromhex(msg))
            except Exception:
                pass
            finally:
                stop_ev.set()
                try:
                    backend.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        def tcp_to_ws():
            try:
                while not stop_ev.is_set():
                    try:
                        data = backend.recv(65536)
                    except TimeoutError:
                        continue
                    if not data:
                        break
                    ws_conn.send(data.hex())
            except Exception:
                pass
            finally:
                stop_ev.set()
                try:
                    ws_conn.close()
                except Exception:
                    pass

        t1 = threading.Thread(target=ws_to_tcp, daemon=True)
        t2 = threading.Thread(target=tcp_to_ws, daemon=True)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        backend.close()

    def close(self):
        self.ws_server.shutdown()
        self._ws_thread.join(timeout=3)
        self.grpc_server.stop(grace=1)


@pytest.fixture
def controllable_ws_bridge():
    bridge = _ControllableWsBridge()
    real_ws_connect = websocketclient.connect

    def local_ws_connect(uri, **kwargs):
        if uri.startswith("wss://mock-bridge.invalid/"):
            target = uri.replace(
                "wss://mock-bridge.invalid/",
                f"ws://127.0.0.1:{bridge.ws_port}/",
                1,
            )
        else:
            target = uri.replace("wss://", "ws://", 1)
        return real_ws_connect(
            target,
            proxy=None,
            **kwargs,
        )

    class _StaticCreds:
        valid = True
        token = "real-e2e-secret-bearer-token"

        def refresh(self, _req):
            pass

    proxy.clear_credentials_cache()
    with (
        mock.patch.object(
            proxy.googleauth, "default", return_value=(_StaticCreds(), "proj")
        ),
        mock.patch.object(
            proxy.websocketclient, "connect", side_effect=local_ws_connect
        ),
    ):
        try:
            yield bridge
        finally:
            bridge.close()
            proxy.clear_credentials_cache()


def test_real_grpc_surfaces_401_403_and_keeps_402_502_503_html_on_backoff(
    controllable_ws_bridge, caplog
):
    bridge = controllable_ws_bridge
    oauth_url = (
        "https://accounts.google.com/o/oauth2/v2/auth"
        "?client_id=spark-connect&response_type=code&state=abc123"
    )
    liveness_modes = []

    def is_active():
        liveness_modes.append(core._GUARD_MODE.get())
        return True

    proxy_logger = "google.cloud.managed_spark_connect.client.proxy"
    with caplog.at_level(logging.DEBUG, logger=proxy_logger):
        with core.ProxiedChannel(
            f"127.0.0.1:{bridge.ws_port}", is_active_callback=is_active
        ) as ch:
            stub = base_pb2_grpc.SparkConnectServiceStub(ch)

            # (a) 401 -> UNAUTHENTICATED with full OAuth URL + Status details,
            # no on_error liveness check, no WARNING logs, no leaked token.
            bridge.reject_response = (
                401,
                f"Sign in required: {oauth_url}".encode(),
                "text/plain",
            )
            with pytest.raises(grpc.RpcError) as exc_401:
                stub.Config(proto.ConfigRequest(session_id="s1"), timeout=5)
            assert exc_401.value.code() == grpc.StatusCode.UNAUTHENTICATED
            assert oauth_url in exc_401.value.details()
            md = dict(exc_401.value.trailing_metadata())
            assert "grpc-status-details-bin" in md
            parsed_status = status_pb2.Status()
            parsed_status.ParseFromString(md["grpc-status-details-bin"])
            assert parsed_status.code == 16
            assert oauth_url in parsed_status.message
            assert "on_error" not in liveness_modes

            # (b) 403 -> PERMISSION_DENIED
            bridge.reject_response = (
                403,
                b"Access denied by org policy",
                "text/plain",
            )
            with pytest.raises(grpc.RpcError) as exc_403:
                stub.Config(proto.ConfigRequest(session_id="s3"), timeout=5)
            assert exc_403.value.code() == grpc.StatusCode.PERMISSION_DENIED
            assert "Access denied by org policy" in exc_403.value.details()
            assert "on_error" not in liveness_modes

        # Verify no WARNING/ERROR logs and no leaked bearer token even at DEBUG.
        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert not warnings
        for record in caplog.records:
            assert "real-e2e-secret-bearer-token" not in record.getMessage()
        assert "real-e2e-secret-bearer-token" not in exc_401.value.details()

        # (c) 402, 502, 503 (even with plain-text bodies) stay on the existing
        # HTTP 502 + gRPC UNAVAILABLE backoff + throttled WARNING path.
        for status_code, body in (
            (402, b"Payment required"),
            (502, b"upstream_reset: backend restarting"),
            (503, b"no healthy upstream"),
        ):
            caplog.clear()
            bridge.reject_response = (status_code, body, "text/plain")
            with core.ProxiedChannel(
                f"127.0.0.1:{bridge.ws_port}", is_active_callback=lambda: True
            ) as err_ch:
                err_stub = base_pb2_grpc.SparkConnectServiceStub(err_ch)
                with pytest.raises(grpc.RpcError) as exc_err:
                    err_stub.Config(
                        proto.ConfigRequest(session_id=f"s-{status_code}"),
                        timeout=5,
                    )
                assert exc_err.value.code() == grpc.StatusCode.UNAVAILABLE
                assert body.decode() not in (exc_err.value.details() or "")
            warn_records = [
                r for r in caplog.records if r.levelno == logging.WARNING
            ]
            assert len(warn_records) == 1

        # (d) HTML 401 and HTML 403 fall back to HTTP 502 (no HTML echoed).
        for status_code in (401, 403):
            bridge.reject_response = (
                status_code,
                b"<!DOCTYPE html><html><body><h1>Auth Page</h1></body></html>",
                "text/html; charset=utf-8",
            )
            with core.ProxiedChannel(
                f"127.0.0.1:{bridge.ws_port}", is_active_callback=lambda: True
            ) as html_ch:
                html_stub = base_pb2_grpc.SparkConnectServiceStub(html_ch)
                with pytest.raises(grpc.RpcError) as exc_html:
                    html_stub.Config(
                        proto.ConfigRequest(session_id="html"), timeout=5
                    )
                assert exc_html.value.code() == grpc.StatusCode.UNAVAILABLE
                assert "<html>" not in (exc_html.value.details() or "")
                assert "Auth Page" not in (exc_html.value.details() or "")


def test_real_grpc_oversized_multibyte_utf8_without_resource_exhausted(
    controllable_ws_bridge,
):
    bridge = controllable_ws_bridge
    prefix = "Sign in at https://accounts.google.com/auth "
    oversized = prefix + ("🔐認証テスト" * 2000)
    assert len(oversized.encode("utf-8")) > 16384

    bridge.reject_response = (401, oversized.encode("utf-8"), "text/plain")
    with core.ProxiedChannel(
        f"127.0.0.1:{bridge.ws_port}", is_active_callback=lambda: True
    ) as ch:
        stub = base_pb2_grpc.SparkConnectServiceStub(ch)
        with pytest.raises(grpc.RpcError) as exc_info:
            stub.Config(proto.ConfigRequest(session_id="big"), timeout=5)

    assert exc_info.value.code() == grpc.StatusCode.UNAUTHENTICATED
    assert exc_info.value.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
    assert exc_info.value.details().startswith(prefix)
    assert exc_info.value.details().endswith("...")


def test_real_grpc_consecutive_401s_then_200_no_exponential_backoff(
    controllable_ws_bridge,
):
    """Consecutive 401s followed by 200 avoid C-core exponential backoff."""
    bridge = controllable_ws_bridge
    bridge.reject_response = (
        401,
        b"Authorize at https://accounts.google.com/o/oauth2/v2/auth?s=1",
        "text/plain",
    )

    with core.ProxiedChannel(
        f"127.0.0.1:{bridge.ws_port}", is_active_callback=lambda: True
    ) as ch:
        stub = base_pb2_grpc.SparkConnectServiceStub(ch)

        t0 = time.monotonic()
        for idx in range(4):
            with pytest.raises(grpc.RpcError) as exc_info:
                stub.Config(
                    proto.ConfigRequest(session_id=f"before-{idx}"), timeout=5
                )
            assert exc_info.value.code() == grpc.StatusCode.UNAUTHENTICATED
            assert "https://accounts.google.com" in exc_info.value.details()

        # User completes 3LO sign-in; upstream flips from 401 to 200.
        bridge.reject_response = None
        resp = stub.Config(
            proto.ConfigRequest(session_id="after-signin"), timeout=5
        )
        total_elapsed = time.monotonic() - t0
        assert resp.session_id == "after-signin"
        # Four consecutive HTTP 502s would incur ~1+1.6+2.56+4.1s (>9s) backoff;
        # GOAWAY(NO_ERROR) returns C-core gRPC to IDLE immediately each time.
        assert total_elapsed < 4.0


def test_real_spark_connect_client_server_spark_version_auth_and_recovery(
    controllable_ws_bridge,
):
    """Real SparkConnectClient -> _server_spark_version -> SessionAuthError."""
    bridge = controllable_ws_bridge
    oauth_url = "https://accounts.google.com/o/oauth2/v2/auth?flow=client-e2e"
    bridge.reject_response = (
        401,
        f"Sign in required: {oauth_url}".encode(),
        "text/plain",
    )

    sid = str(uuid.uuid4())
    url = f"sc://mock-bridge.invalid:443/;session_id={sid};use_ssl=true"
    builder = core.ManagedSparkChannelBuilder(
        url, is_active_callback=lambda: True
    )
    spark = ConnectSparkSession(connection=builder)
    try:
        with pytest.raises(SessionAuthError) as exc_info:
            session_mod._server_spark_version(spark, timeout=5)
        assert oauth_url in str(exc_info.value)

        # After sign-in, the exact same client/session returns Spark version.
        bridge.reject_response = None
        assert session_mod._server_spark_version(spark, timeout=5) == "4.0.2"
    finally:
        spark.client.close()


# --------------------------------------------------------------------------
# 6. Session lifecycle preservation across sign-in (session.py)
# --------------------------------------------------------------------------


def test_server_spark_version_surfaces_unauthenticated_and_permission_denied():
    oauth_msg = "Sign in at https://accounts.google.com/o/oauth2/v2/auth?x=1"

    # Direct grpc.RpcError (UNAUTHENTICATED)
    s1 = mock.Mock()
    type(s1).version = mock.PropertyMock(
        side_effect=_FakeRpcError(grpc.StatusCode.UNAUTHENTICATED, oauth_msg)
    )
    with pytest.raises(SessionAuthError) as exc1:
        session_mod._server_spark_version(s1)
    assert str(exc1.value) == oauth_msg

    # SparkConnectGrpcException raised `from None` inside `except grpc.RpcError`
    # preserves the grpc.RpcError on `__context__`.
    def raise_wrapped_permission_denied():
        try:
            raise _FakeRpcError(
                grpc.StatusCode.PERMISSION_DENIED, "Org policy denied"
            )
        except grpc.RpcError:
            raise SparkConnectGrpcException("Org policy denied") from None

    s2 = mock.Mock()
    type(s2).version = mock.PropertyMock(
        side_effect=raise_wrapped_permission_denied
    )
    with pytest.raises(SessionAuthError) as exc2:
        session_mod._server_spark_version(s2)
    assert "Org policy denied" in str(exc2.value)

    # Non-auth UNAVAILABLE still returns None (handled by liveness check).
    s3 = mock.Mock()
    type(s3).version = mock.PropertyMock(
        side_effect=_FakeRpcError(grpc.StatusCode.UNAVAILABLE, "temporary")
    )
    assert session_mod._server_spark_version(s3) is None


def test_get_or_create_preserves_live_session_across_auth_pending_and_reuses_it(
    dataproc_mocks, monkeypatch
):
    mocks = dataproc_mocks
    monkeypatch.setenv(
        "MANAGED_SPARK_CONNECT_SESSION_TERMINATE_AT_EXIT", "true"
    )
    oauth_msg = "Sign in at https://accounts.google.com/o/oauth2/v2/auth?flow=1"

    terminate_atexit_hooks = []
    unregistered_hooks = []

    def record_atexit(fn, *args, **kwargs):
        if "_register_atexit_terminate" in getattr(fn, "__qualname__", ""):
            terminate_atexit_hooks.append(fn)

    def record_unregister(fn):
        unregistered_hooks.append(fn)

    monkeypatch.setattr(session_mod.atexit, "register", record_atexit)
    monkeypatch.setattr(session_mod.atexit, "unregister", record_unregister)

    calls = iter(
        [
            SessionAuthError(oauth_msg),
            SessionAuthError(oauth_msg),
            "4.0.2",
        ]
    )

    def fake_spark_version(_session, timeout=None):
        outcome = next(calls)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def _builder():
        return ManagedSparkSession.builder.projectId("test-project").location(
            "test-region"
        )

    # Ensure get_session returns ACTIVE during reuse calls.
    mocks["client"].get_session.return_value = mocks["response"]

    with mock.patch.object(
        session_mod, "_server_spark_version", side_effect=fake_spark_version
    ):
        # Attempt 1: CreateSession succeeds, first RPC hits 401.
        with pytest.raises(SessionAuthError, match="accounts.google.com"):
            _builder().getOrCreate()

        live = ManagedSparkSession._default_session
        assert live is not None
        assert live._auth_pending is True
        assert not live.client.is_closed
        assert ManagedSparkSession._active_s8s_session_id == mocks["session_id"]
        mocks["client"].create_session.assert_called_once()
        mocks["client"].terminate_session.assert_not_called()
        assert len(terminate_atexit_hooks) == 1

        # Attempt 2: Still unauthenticated -> re-raises, keeps live session,
        # no duplicate create_session, no duplicate atexit hook.
        with pytest.raises(SessionAuthError, match="accounts.google.com"):
            _builder().getOrCreate()

        assert ManagedSparkSession._default_session is live
        assert live._auth_pending is True
        mocks["client"].create_session.assert_called_once()
        mocks["client"].terminate_session.assert_not_called()
        assert len(terminate_atexit_hooks) == 1

        # Attempt 3: User completed sign-in -> reuses exact same live session!
        with mock.patch.object(
            ManagedSparkSession.Builder, "_print_session_created_message"
        ) as print_created:
            reused = _builder().getOrCreate()

        try:
            assert reused is live
            assert reused._auth_pending is False
            assert reused._spark_version == "4.0.2"
            mocks["client"].create_session.assert_called_once()
            mocks["client"].terminate_session.assert_not_called()
            assert len(terminate_atexit_hooks) == 1
            print_created.assert_called_once_with("(Spark 4.0.2)")
        finally:
            reused.stop()

        # Stopping the session unregisters its atexit termination callback.
        assert terminate_atexit_hooks[0] in unregistered_hooks


def test_auth_pending_not_bypassed_on_transient_get_session_error(
    dataproc_mocks,
):
    mocks = dataproc_mocks
    oauth_msg = "Sign in at https://accounts.google.com/o/oauth2/v2/auth?fail=1"

    calls = iter(
        [
            SessionAuthError(oauth_msg),
            SessionAuthError(oauth_msg),
            "4.0.2",
        ]
    )

    def fake_spark_version(_session, timeout=None):
        outcome = next(calls)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def _builder():
        return ManagedSparkSession.builder.projectId("test-project").location(
            "test-region"
        )

    with mock.patch.object(
        session_mod, "_server_spark_version", side_effect=fake_spark_version
    ):
        with pytest.raises(SessionAuthError, match="accounts.google.com"):
            _builder().getOrCreate()

        live = ManagedSparkSession._default_session
        assert live is not None
        assert live._auth_pending is True

        # Transient Dataproc GetSession outage must NOT bypass _auth_pending.
        mocks["client"].get_session.side_effect = ServiceUnavailable(
            "dataproc transiently unavailable"
        )
        reused = None
        try:
            with pytest.raises(SessionAuthError, match="accounts.google.com"):
                _builder().getOrCreate()
            assert live._auth_pending is True

            # Once sign-in succeeds, verification clears _auth_pending and
            # prints the created message even while GetSession is flaky.
            with mock.patch.object(
                ManagedSparkSession.Builder, "_print_session_created_message"
            ) as print_created:
                reused = _builder().getOrCreate()

            assert reused is live
            assert reused._auth_pending is False
            assert reused._spark_version == "4.0.2"
            print_created.assert_called_once_with("(Spark 4.0.2)")
        finally:
            mocks["client"].get_session.side_effect = None
            if reused is not None:
                reused.stop()


def test_auth_pending_session_died_during_signin_creates_fresh_session(
    dataproc_mocks, monkeypatch
):
    mocks = dataproc_mocks
    monkeypatch.setenv(session_mod.SESSION_START_RETRIES_ENV, "0")
    monkeypatch.setenv(
        "MANAGED_SPARK_CONNECT_SESSION_TERMINATE_AT_EXIT", "true"
    )

    registered = []
    unregistered = []

    def record_register(fn, *args, **kwargs):
        if "_register_atexit_terminate" in getattr(fn, "__qualname__", ""):
            registered.append(fn)

    monkeypatch.setattr(session_mod.atexit, "register", record_register)
    monkeypatch.setattr(session_mod.atexit, "unregister", unregistered.append)

    session_ids = iter(["sc-first", "sc-second"])
    monkeypatch.setattr(
        ManagedSparkSession.Builder,
        "generate_session_id",
        staticmethod(lambda: next(session_ids)),
    )

    uuid1 = str(uuid.uuid4())
    uuid2 = str(uuid.uuid4())
    first_resp = session_response("sc-first", uuid1)
    second_resp = session_response("sc-second", uuid2)
    mocks["client"].create_session.return_value.result.side_effect = [
        first_resp,
        second_resp,
    ]

    # First getOrCreate hits SessionAuthError -> preserves sc-first.
    outcomes = iter([SessionAuthError("Sign in first"), "4.0.2"])

    def fake_spark_version(_session, timeout=None):
        val = next(outcomes)
        if isinstance(val, BaseException):
            raise val
        return val

    def _builder():
        return ManagedSparkSession.builder.projectId("test-project").location(
            "test-region"
        )

    with mock.patch.object(
        session_mod, "_server_spark_version", side_effect=fake_spark_version
    ):
        with pytest.raises(SessionAuthError):
            _builder().getOrCreate()

        first_session = ManagedSparkSession._default_session
        assert first_session is not None
        assert first_session._auth_pending is True
        assert len(registered) == 1
        first_hook = registered[0]

        # While the user was signing in, sc-first terminated on Dataproc.
        dead = session_response("sc-first", uuid1)
        dead.state = session_mod.Session.State.TERMINATED
        mocks["client"].get_session.return_value = dead

        fresh = _builder().getOrCreate()
        try:
            assert fresh is not first_session
            assert first_session.client.is_closed
            assert first_hook in unregistered
            assert ManagedSparkSession._active_s8s_session_id == "sc-second"
            assert fresh._auth_pending is False
            assert mocks["client"].create_session.call_count == 2
            # Abandoned dead pending session did not call terminate_session.
            mocks["client"].terminate_session.assert_not_called()
        finally:
            mocks["client"].create_session.return_value.result.side_effect = (
                None
            )
            fresh.stop()


def test_auth_pending_session_fails_recheck_as_dead_recreates_fresh_session(
    dataproc_mocks, monkeypatch
):
    mocks = dataproc_mocks
    monkeypatch.setenv(session_mod.SESSION_START_RETRIES_ENV, "0")
    session_ids = iter(["sc-first", "sc-second"])
    monkeypatch.setattr(
        ManagedSparkSession.Builder,
        "generate_session_id",
        staticmethod(lambda: next(session_ids)),
    )

    uuid1 = str(uuid.uuid4())
    uuid2 = str(uuid.uuid4())
    first_resp = session_response("sc-first", uuid1)
    second_resp = session_response("sc-second", uuid2)
    mocks["client"].create_session.return_value.result.side_effect = [
        first_resp,
        second_resp,
    ]

    # Reuse check initially sees ACTIVE, then _check_new_session sees dead.
    dead_resp = session_response("sc-first", uuid1)
    dead_resp.state = session_mod.Session.State.FAILED
    dead_resp.state_message = "Idle TTL expired"
    mocks["client"].get_session.side_effect = [first_resp, dead_resp]

    outcomes = iter([SessionAuthError("Sign in first"), None, "4.0.2"])

    def fake_spark_version(_session, timeout=None):
        val = next(outcomes)
        if isinstance(val, BaseException):
            raise val
        return val

    def _builder():
        return ManagedSparkSession.builder.projectId("test-project").location(
            "test-region"
        )

    with mock.patch.object(
        session_mod, "_server_spark_version", side_effect=fake_spark_version
    ):
        with pytest.raises(SessionAuthError):
            _builder().getOrCreate()

        first_session = ManagedSparkSession._default_session
        assert first_session is not None
        assert first_session._auth_pending is True

        fresh = _builder().getOrCreate()
        try:
            assert fresh is not first_session
            assert first_session.client.is_closed
            assert ManagedSparkSession._active_s8s_session_id == "sc-second"
            assert fresh._auth_pending is False
            assert mocks["client"].create_session.call_count == 2
            mocks["client"].terminate_session.assert_not_called()
        finally:
            mocks["client"].create_session.return_value.result.side_effect = (
                None
            )
            mocks["client"].get_session.side_effect = None
            fresh.stop()


def test_add_artifacts_pypi_propagates_session_auth_error(dataproc_mocks):
    """addArtifacts(pypi=True) must not re-wrap SessionAuthError."""
    oauth_msg = "Sign in at https://accounts.google.com/o/oauth2/v2/auth?pypi=1"
    spark = (
        ManagedSparkSession.builder.projectId("test-project")
        .location("test-region")
        .getOrCreate()
    )
    try:
        # Force _pypi_install_command() to probe _server_spark_version(self).
        spark._runtime_version = None
        spark._spark_version = None
        with mock.patch.object(
            session_mod,
            "_server_spark_version",
            side_effect=SessionAuthError(oauth_msg),
        ):
            with pytest.raises(SessionAuthError) as exc_info:
                spark.addArtifacts("requests==2.32.0", pypi=True)
        assert str(exc_info.value) == oauth_msg
    finally:
        spark.stop()


def test_existing_session_attach_surfaces_session_auth_error_and_recovers(
    dataproc_mocks, monkeypatch
):
    """Attaching to an ACTIVE remote session surfaces SessionAuthError."""
    mocks = dataproc_mocks
    monkeypatch.setenv(
        "MANAGED_SPARK_CONNECT_SESSION_TERMINATE_AT_EXIT", "true"
    )
    monkeypatch.setattr(
        "google.cloud.managed_spark_connect.environment.is_interactive",
        lambda: True,
    )
    monkeypatch.setattr(
        "google.cloud.managed_spark_connect.environment"
        ".is_interactive_terminal",
        lambda: True,
    )

    terminate_atexit_hooks = []

    def record_atexit(fn, *args, **kwargs):
        if "_register_atexit_terminate" in getattr(fn, "__qualname__", ""):
            terminate_atexit_hooks.append(fn)

    monkeypatch.setattr(session_mod.atexit, "register", record_atexit)

    existing_id = "sc-existing-attach"
    existing_resp = session_response(existing_id, str(uuid.uuid4()))
    mocks["client"].get_session.return_value = existing_resp

    oauth_msg = "Sign in at https://accounts.google.com/o/oauth2/v2/auth?att=1"
    outcomes = iter(
        [
            SessionAuthError(oauth_msg),
            SessionAuthError(oauth_msg),
            "4.0.2",
        ]
    )

    def fake_spark_version(_session, timeout=None):
        val = next(outcomes)
        if isinstance(val, BaseException):
            raise val
        return val

    def _builder():
        return (
            ManagedSparkSession.builder.projectId("test-project")
            .location("test-region")
            .sessionId(existing_id)
        )

    with (
        mock.patch.object(
            session_mod, "_server_spark_version", side_effect=fake_spark_version
        ),
        mock.patch.object(
            ManagedSparkSession.Builder, "_print_existing_session_message"
        ) as print_existing,
    ):
        # Attempt 1: remote session is ACTIVE, interactive attach hits 401.
        with pytest.raises(SessionAuthError, match="accounts.google.com"):
            _builder().getOrCreate()

        live = ManagedSparkSession._default_session
        assert live is not None
        assert live._auth_pending is True
        assert live._auth_pending_existing is True
        print_existing.assert_not_called()
        mocks["client"].create_session.assert_not_called()
        assert not terminate_atexit_hooks

        # Attempt 2: still unauthenticated -> re-raises, keeps live session.
        with pytest.raises(SessionAuthError, match="accounts.google.com"):
            _builder().getOrCreate()
        assert ManagedSparkSession._default_session is live
        assert live._auth_pending is True
        print_existing.assert_not_called()

        # Attempt 3: after sign-in -> finishes attach with existing message.
        attached = _builder().getOrCreate()
        try:
            assert attached is live
            assert attached._auth_pending is False
            assert attached._auth_pending_existing is False
            assert attached._spark_version == "4.0.2"
            print_existing.assert_called_once_with(existing_id, "(Spark 4.0.2)")
            mocks["client"].create_session.assert_not_called()
            assert not terminate_atexit_hooks
        finally:
            attached.stop()
