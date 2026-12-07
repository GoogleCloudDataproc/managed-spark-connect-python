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
import inspect
import socket
import threading
import time
from unittest import mock

import pytest

from google.cloud.managed_spark_connect.client.proxy import connect_sockets


@pytest.fixture
def test_message():
    return """
    ABCD
    EFG
    HIJK
    LMNOP
    QRS
    TUV
    WX
    Y
    Z
    """


@pytest.fixture(params=[None, 0.1])
def outgoing_socket_timeout(request):
    return request.param


@pytest.fixture(params=[0, 0.1, 0.2])
def backend_wait(request):
    return request.param


@pytest.fixture(params=[None, 0.1])
def incoming_socket_timeout(request):
    return request.param


@pytest.fixture(params=[0, 0.1, 0.2])
def client_wait(request):
    return request.param


@pytest.fixture
def echo_server_conn(outgoing_socket_timeout, backend_wait):
    def echo_messages(conn):
        while True:
            try:
                time.sleep(backend_wait)
                bs = conn.recv(1024)
                if not bs:
                    return
                time.sleep(backend_wait)
                while bs:
                    try:
                        conn.send(bs)
                        bs = None
                    except TimeoutError:
                        pass
            except TimeoutError:
                pass

    def echo_server(server_socket):
        while True:
            try:
                conn, _ = server_socket.accept()
            except ConnectionAbortedError:
                return
            conn.settimeout(outgoing_socket_timeout)
            t = threading.Thread(target=echo_messages, args=[conn], daemon=True)
            t.start()

    with socket.create_server(("127.0.0.1", 0)) as server_socket:
        t = threading.Thread(
            target=echo_server, args=[server_socket], daemon=True
        )
        t.start()
        yield socket.create_connection(server_socket.getsockname())


def test_echo_server(echo_server_conn, test_message):
    sent = []
    received = []
    for line in test_message.split():
        sent.append(line)
        echo_server_conn.send(line.encode())
        received.append(echo_server_conn.recv(1024).decode())
    assert "\n".join(sent) == "\n".join(received)


@pytest.fixture
def proxy_server_conn(incoming_socket_timeout, echo_server_conn):
    def proxy_server(server_socket):
        conn_number = 0
        while True:
            try:
                incoming_conn, _ = server_socket.accept()
            except ConnectionAbortedError:
                return
            t = threading.Thread(
                target=connect_sockets,
                args=[conn_number, incoming_conn, echo_server_conn],
                daemon=True,
            )
            t.start()
            conn_number += 1

    with socket.create_server(("127.0.0.1", 0)) as server_socket:
        t = threading.Thread(
            target=proxy_server, args=[server_socket], daemon=True
        )
        t.start()
        conn = socket.create_connection(server_socket.getsockname())
        conn.settimeout(incoming_socket_timeout)
        yield conn


def retry_on_timeouts(method, arg):
    while True:
        try:
            return method(arg)
        except TimeoutError:
            pass


def test_proxy_with_timeouts(client_wait, proxy_server_conn, test_message):
    sent = []
    received = []
    for line in test_message.split():
        time.sleep(client_wait)
        sent.append(line)
        retry_on_timeouts(proxy_server_conn.send, line.encode())
        time.sleep(client_wait)
        received.append(
            retry_on_timeouts(proxy_server_conn.recv, 1024).decode()
        )
    assert "\n".join(sent) == "\n".join(received)


# --------------------------------------------------------------------------
# HTTP CONNECT local proxy authentication
# --------------------------------------------------------------------------


def _test_proxy_auth(token="test-secret-token"):
    from google.cloud.managed_spark_connect.client import proxy

    return proxy._make_proxy_auth_header(token)


def _send_connect(sock, auth_header, target=None, version="HTTP/1.1"):
    from google.cloud.managed_spark_connect.client import proxy

    if target is None:
        target = proxy._HTTP_CONNECT_TARGET
    req = (
        f"CONNECT {target} {version}\r\n"
        f"Host: {target}\r\n"
        f"Proxy-Authorization: {auth_header}\r\n"
        "\r\n"
    ).encode("ascii")
    sock.sendall(req)


def _recv_http_response(sock):
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def test_proxy_generates_unique_256_bit_tokens_and_rejects_invalid_tokens():
    from google.cloud.managed_spark_connect.client import proxy

    assert not issubclass(proxy.ProxyAuthError, OSError)

    p1 = proxy.ManagedSparkSessionProxy(0, "h")
    p2 = proxy.ManagedSparkSessionProxy(0, "h")
    assert p1.proxy_authorization != p2.proxy_authorization
    assert p1.proxy_authorization.startswith("Basic ")
    assert len(p1._auth_token) >= 43

    opts = dict(p1.grpc_channel_options())
    assert opts["grpc.enable_http_proxy"] == 0
    assert opts["grpc.address_http_proxy_enabled_addresses"] == ""
    assert opts["grpc.http_connect_server"] == proxy._HTTP_CONNECT_TARGET
    assert (
        opts["grpc.http_connect_headers"]
        == f"Proxy-Authorization:{p1.proxy_authorization}"
    )

    with pytest.raises(TypeError):
        proxy.ManagedSparkSessionProxy(0, "h", auth_token="caller-supplied")

    for bad in (
        "",
        "has:colon",
        "has space",
        "has\r\nnewline",
        "non-ascii-\u00e9",
    ):
        with pytest.raises(ValueError):
            proxy._make_proxy_auth_header(bad)


def test_forward_connection_fails_closed_without_expected_proxy_auth():
    from google.cloud.managed_spark_connect.client import proxy

    with mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge:
        with pytest.raises(TypeError):
            proxy.forward_connection(1, mock.MagicMock(), ("127.0.0.1", 1), "h")
        for bad_auth in (None, ""):
            conn = mock.MagicMock()
            with pytest.raises(ValueError):
                proxy.forward_connection(
                    1,
                    conn,
                    ("127.0.0.1", 1),
                    "h",
                    expected_proxy_auth=bad_auth,
                )
            # conn must still be entered/closed via `with conn:` on ValueError.
            conn.__enter__.assert_called_once()
            conn.__exit__.assert_called_once()
    connect_bridge.assert_not_called()


def test_forward_connection_sets_tcp_nodelay_and_ignores_oserror():
    from google.cloud.managed_spark_connect.client import proxy

    for setsockopt_err in (None, OSError("not a TCP socket")):
        conn = mock.MagicMock()
        if setsockopt_err is not None:
            conn.setsockopt.side_effect = setsockopt_err
        with (
            mock.patch.object(
                proxy, "authenticate_connect_handshake", return_value=b""
            ),
            mock.patch.object(
                proxy, "connect_tcp_bridge", return_value=mock.MagicMock()
            ),
            mock.patch.object(proxy, "connect_sockets"),
        ):
            proxy.forward_connection(
                1,
                conn,
                ("127.0.0.1", 1),
                "h",
                expected_proxy_auth=_test_proxy_auth(),
            )
        conn.setsockopt.assert_called_once_with(
            socket.IPPROTO_TCP, socket.TCP_NODELAY, 1
        )


def test_proxy_run_sets_tcp_nodelay_on_accepted_socket():
    from google.cloud.managed_spark_connect.client import proxy

    accepted_nodelay = []
    done = threading.Event()

    def fake_connect_sockets(conn_number, conn, backend_socket):
        accepted_nodelay.append(
            conn.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
        )
        done.set()

    with (
        mock.patch.object(
            proxy, "connect_tcp_bridge", return_value=mock.MagicMock()
        ),
        mock.patch.object(
            proxy, "connect_sockets", side_effect=fake_connect_sockets
        ),
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        try:
            with socket.create_connection(("127.0.0.1", p.port)) as client:
                _send_connect(client, p.proxy_authorization)
                assert _recv_http_response(client) == proxy._HTTP_200_RESPONSE
                assert done.wait(timeout=5)
        finally:
            p.stop()

    assert len(accepted_nodelay) == 1
    assert accepted_nodelay[0] != 0


def test_proxy_stop_closes_listener():
    from google.cloud.managed_spark_connect.client import proxy

    p = proxy.ManagedSparkSessionProxy(0, "h")
    p.start()
    port = p.port
    p.stop()
    # Give accept thread a moment to unwind; connecting should fail quickly.
    deadline = time.monotonic() + 2.0
    refused = False
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                time.sleep(0.02)
        except OSError:
            refused = True
            break
    assert refused


@pytest.mark.parametrize(
    "raw_request,expected_status",
    [
        # Raw HTTP/2 client connection preface (unauthenticated gRPC client)
        (b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", b"405 Method Not Allowed"),
        # GET request instead of CONNECT
        (
            b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
            b"405 Method Not Allowed",
        ),
        # CONNECT without Proxy-Authorization
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Host: managed-spark-connect-proxy.invalid:443\r\n\r\n",
            b"407 Proxy Authentication Required",
        ),
        # CONNECT with wrong Proxy-Authorization
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic d3Jvbmc6dG9rZW4=\r\n\r\n",
            b"407 Proxy Authentication Required",
        ),
        # CONNECT with wrong authority target
        (
            b"CONNECT evil.example:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Invalid HTTP version
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/2.0\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Malformed header without colon
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"BadHeaderLine\r\n\r\n",
            b"400 Bad Request",
        ),
        # Whitespace before colon in header name (RFC 9110 §5.1)
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization : Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Non-ASCII bytes in header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Bad: \xff\xfe\r\n\r\n",
            b"400 Bad Request",
        ),
        # Bare LF inside header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Bare CR inside header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Obsolete header line folding (obs-fold)
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Foo: a\r\n"
            b" folded\r\n\r\n",
            b"400 Bad Request",
        ),
        # Leading empty line before request line
        (
            b"\r\nCONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        # Non-tchar delimiter in header name
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Bad(Name): ok\r\n\r\n",
            b"400 Bad Request",
        ),
        # ASCII NUL / CTL in header value
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Bad: foo\x00bar\r\n\r\n",
            b"400 Bad Request",
        ),
    ],
)
def test_proxy_rejects_unauthenticated_and_malformed_requests_before_ws(
    raw_request, expected_status, caplog
):
    import logging

    from google.cloud.managed_spark_connect.client import proxy

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge,
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        try:
            with socket.create_connection(("127.0.0.1", p.port)) as client:
                client.settimeout(5)
                client.sendall(raw_request)
                resp = _recv_http_response(client)
            assert expected_status in resp
        finally:
            p.stop()
    connect_bridge.assert_not_called()
    for secret in (p._auth_token, p.proxy_authorization, "d3Jvbmc6dG9rZW4="):
        assert secret not in caplog.text


def test_parse_connect_request_http10_lowercase_header_and_ows():
    from google.cloud.managed_spark_connect.client import proxy

    expected = _test_proxy_auth("valid-secret")
    raw = (
        f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.0\r\n"
        f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
        "User-Agent: grpc-httpcli/0.0\r\n"
        f"proxy-authorization:\t {expected} \t"
    ).encode("ascii")
    proxy._parse_connect_request(raw, proxy._HTTP_CONNECT_TARGET, expected)


def test_authenticate_handles_fragmented_tcp_reads_and_exact_header_limit():
    from google.cloud.managed_spark_connect.client import proxy

    expected = _test_proxy_auth("frag-secret")

    # Request delivered across multiple small writes, splitting inside \r\n\r\n.
    client, server = socket.socketpair()
    with client, server:
        full_req = (
            f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.0\r\n"
            f"Host: {proxy._HTTP_CONNECT_TARGET}\r\n"
            "User-Agent: grpc-httpcli/0.0\r\n"
            f"proxy-authorization:\t{expected}\t\r\n\r\n"
        ).encode("ascii")
        chunks = [
            full_req[:15],
            full_req[15:45],
            full_req[45:-2],
            full_req[-2:],
        ]

        def trickle_valid():
            for chunk in chunks:
                client.sendall(chunk)
                time.sleep(0.01)

        t = threading.Thread(target=trickle_valid, daemon=True)
        t.start()
        leftover = proxy.authenticate_connect_handshake(server, expected)
        t.join(timeout=2)
        assert leftover == b""

    # Exact 4096-byte header block (inclusive of \r\n\r\n) is accepted.
    prefix = (
        f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
        f"Proxy-Authorization: {expected}\r\n"
        "X-Pad: "
    ).encode("ascii")
    suffix = b"\r\n\r\n"
    exact_pad = proxy._HTTP_CONNECT_MAX_HEADER_BYTES - len(prefix) - len(suffix)
    client_ok, server_ok = socket.socketpair()
    with client_ok, server_ok:
        client_ok.sendall(prefix + (b"a" * exact_pad) + suffix)
        assert proxy.authenticate_connect_handshake(server_ok, expected) == b""

    # 4097-byte header block (1 byte over) is rejected with 431.
    client_over, server_over = socket.socketpair()
    with client_over, server_over:
        client_over.sendall(prefix + (b"a" * (exact_pad + 1)) + suffix)
        with pytest.raises(proxy.ProxyAuthError) as exc_info:
            proxy.authenticate_connect_handshake(server_over, expected)
        assert exc_info.value.code == "too_large"
        client_over.settimeout(2)
        assert b"431 Request Header Fields Too Large" in _recv_http_response(
            client_over
        )


def test_authenticate_rejects_duplicate_oversized_timeout_trickle_eof_and_rst():
    from google.cloud.managed_spark_connect.client import proxy

    expected = _test_proxy_auth("good-token")
    wrong = _test_proxy_auth("bad-token")

    # Duplicate Proxy-Authorization headers -> 407
    for first, second in (
        (expected, wrong),
        (wrong, expected),
        (expected, expected),
    ):
        client, server = socket.socketpair()
        with client, server:
            client.sendall(
                (
                    f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
                    f"Proxy-Authorization: {first}\r\n"
                    f"Proxy-Authorization: {second}\r\n"
                    "\r\n"
                ).encode("ascii")
            )
            with pytest.raises(proxy.ProxyAuthError, match="duplicate") as exc:
                proxy.authenticate_connect_handshake(server, expected)
            assert exc.value.code == "duplicate_auth"
            client.settimeout(2)
            assert b"407 Proxy Authentication Required" in _recv_http_response(
                client
            )

    # Oversized header (> 4 KiB) -> 431
    client, server = socket.socketpair()
    with client, server:
        client.sendall(
            b"CONNECT " + b"A" * (proxy._HTTP_CONNECT_MAX_HEADER_BYTES + 100)
        )
        with pytest.raises(proxy.ProxyAuthError, match="maximum size") as exc:
            proxy.authenticate_connect_handshake(server, expected)
        assert exc.value.code == "too_large"
        client.settimeout(2)
        assert b"431 Request Header Fields Too Large" in _recv_http_response(
            client
        )

    # Slow-loris timeout -> ProxyAuthError
    client2, server2 = socket.socketpair()
    with client2, server2:
        client2.sendall(b"CONNECT ")
        with pytest.raises(proxy.ProxyAuthError, match="timed out") as exc2:
            proxy.authenticate_connect_handshake(
                server2, expected, timeout_s=0.05
            )
        assert exc2.value.code == "timeout"

    # Trickle slow-loris (1 byte per interval) -> total deadline triggers timeout
    client_t, server_t = socket.socketpair()
    stop_trickle = threading.Event()
    with client_t, server_t:

        def trickle():
            while not stop_trickle.is_set():
                try:
                    client_t.sendall(b"X")
                except OSError:
                    return
                time.sleep(0.015)

        tt = threading.Thread(target=trickle, daemon=True)
        tt.start()
        try:
            with pytest.raises(
                proxy.ProxyAuthError, match="timed out"
            ) as exc_t:
                proxy.authenticate_connect_handshake(
                    server_t, expected, timeout_s=0.08
                )
            assert exc_t.value.code == "timeout"
        finally:
            stop_trickle.set()
            tt.join(timeout=2)

    # Immediate EOF -> ProxyAuthError(code="closed")
    client3, server3 = socket.socketpair()
    with server3:
        client3.close()
        with pytest.raises(proxy.ProxyAuthError, match="closed") as exc3:
            proxy.authenticate_connect_handshake(server3, expected)
        assert exc3.value.code == "closed"

    # Non-timeout socket OSError (e.g. TCP RST / ConnectionResetError)
    rst_sock = mock.MagicMock()
    rst_sock.recv.side_effect = ConnectionResetError("connection reset by peer")
    with pytest.raises(proxy.ProxyAuthError) as exc_rst:
        proxy.authenticate_connect_handshake(rst_sock, expected)
    assert exc_rst.value.code == "socket_error"


def test_proxy_rst_mid_handshake_logged_as_auth_rejection(caplog):
    import logging
    import struct

    from google.cloud.managed_spark_connect.client import proxy

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge,
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        try:
            s = socket.create_connection(("127.0.0.1", p.port))
            s.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            s.sendall(b"CONNECT ")
            s.close()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if any(
                    "Rejected unauthenticated proxy connection" in r.message
                    for r in caplog.records
                ):
                    break
                time.sleep(0.01)
            assert any(
                "Rejected unauthenticated proxy connection" in r.message
                for r in caplog.records
            )
            assert p._conn_failure_logged is False
            assert not any(
                "Proxy connection" in r.message for r in caplog.records
            )
        finally:
            p.stop()
    connect_bridge.assert_not_called()


def test_failed_connections_warn_once_until_one_succeeds(caplog):
    import logging

    from google.cloud.managed_spark_connect.client import proxy

    p = proxy.ManagedSparkSessionProxy(0, "h")
    failures = []

    def fake_forward_connection(*args, on_backend_open=None, **kwargs):
        if failures:
            raise ConnectionError(failures.pop(0))
        on_backend_open(mock.Mock())

    def levels():
        out = [
            r.levelno
            for r in caplog.records
            if r.getMessage().startswith("Proxy connection")
        ]
        caplog.clear()
        return out

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "forward_connection", fake_forward_connection),
    ):
        failures[:] = ["503", "503"]
        p._handle_connection(1, mock.Mock(), None)
        p._handle_connection(2, mock.Mock(), None)
        assert levels() == [logging.WARNING, logging.DEBUG]

        p._handle_connection(3, mock.Mock(), None)  # Succeeds.
        failures[:] = ["503"]
        p._handle_connection(4, mock.Mock(), None)
        assert levels() == [logging.WARNING]


def test_proxy_throttles_repeated_auth_rejection_warnings(caplog):
    import logging

    from google.cloud.managed_spark_connect.client import proxy

    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "connect_tcp_bridge"),
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        try:
            for _ in range(3):
                with socket.create_connection(("127.0.0.1", p.port)) as client:
                    client.settimeout(5)
                    client.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    assert b"405 Method Not Allowed" in _recv_http_response(
                        client
                    )
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if (
                    sum(
                        1
                        for r in caplog.records
                        if "Rejected unauthenticated proxy connection"
                        in r.message
                    )
                    >= 3
                ):
                    break
                time.sleep(0.01)
        finally:
            p.stop()
    reject_recs = [
        r
        for r in caplog.records
        if "Rejected unauthenticated proxy connection" in r.message
    ]
    assert len(reject_recs) == 3
    assert [r.levelno for r in reject_recs] == [
        logging.WARNING,
        logging.DEBUG,
        logging.DEBUG,
    ]


def test_proxy_caps_concurrent_pending_handshakes(monkeypatch, caplog):
    import logging

    from google.cloud.managed_spark_connect.client import proxy

    monkeypatch.setattr(proxy, "_MAX_CONCURRENT_HANDSHAKES", 2)
    with caplog.at_level(logging.DEBUG, logger=proxy.__name__):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        held = []
        try:
            for _ in range(2):
                c = socket.create_connection(("127.0.0.1", p.port))
                c.sendall(b"CONNECT ")
                held.append(c)
            deadline = time.monotonic() + 3.0
            while p._conn_number < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert p._conn_number == 2

            with socket.create_connection(("127.0.0.1", p.port)) as overflow:
                overflow.settimeout(2.0)
                assert overflow.recv(1024) == b""

            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if any(
                    "too many concurrent handshakes" in r.message
                    for r in caplog.records
                ):
                    break
                time.sleep(0.01)
            assert any(
                "too many concurrent handshakes" in r.message
                for r in caplog.records
            )

            for c in held:
                c.close()
            held.clear()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if p._handshake_slots.acquire(blocking=False):
                    p._handshake_slots.release()
                    break
                time.sleep(0.02)

            with mock.patch.object(
                proxy, "connect_tcp_bridge", side_effect=OSError("bridge down")
            ):
                with socket.create_connection(
                    ("127.0.0.1", p.port)
                ) as ok_client:
                    ok_client.settimeout(3.0)
                    _send_connect(ok_client, p.proxy_authorization)
                    assert b"502 Bad Gateway" in _recv_http_response(ok_client)
        finally:
            for c in held:
                c.close()
            p.stop()


def test_proxy_accept_loop_survives_emfile_and_thread_start_error(monkeypatch):
    import errno

    from google.cloud.managed_spark_connect.client import proxy

    real_create_server = socket.create_server
    emfile_injected = False

    class FlakyAcceptSocket:

        def __init__(self, real_sock):
            self._sock = real_sock

        def accept(self):
            nonlocal emfile_injected
            if not emfile_injected:
                emfile_injected = True
                raise OSError(errno.EMFILE, "Too many open files")
            return self._sock.accept()

        def __enter__(self):
            self._sock.__enter__()
            return self

        def __exit__(self, *args):
            return self._sock.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self._sock, name)

    monkeypatch.setattr(
        proxy.socket,
        "create_server",
        lambda *a, **kw: FlakyAcceptSocket(real_create_server(*a, **kw)),
    )

    real_start = threading.Thread.start
    start_failed = False

    def flaky_start(self):
        nonlocal start_failed
        if (
            not start_failed
            and getattr(self, "_target", None) is not None
            and getattr(self._target, "__name__", "") == "_handle_connection"
        ):
            start_failed = True
            raise RuntimeError("can't start new thread")
        return real_start(self)

    monkeypatch.setattr(threading.Thread, "start", flaky_start)

    with mock.patch.object(
        proxy, "connect_tcp_bridge", side_effect=OSError("bridge down")
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h")
        p.start()
        try:
            with socket.create_connection(("127.0.0.1", p.port)) as c1:
                c1.settimeout(3.0)
                assert c1.recv(1024) == b""
            with socket.create_connection(("127.0.0.1", p.port)) as c2:
                c2.settimeout(3.0)
                _send_connect(c2, p.proxy_authorization)
                assert b"502 Bad Gateway" in _recv_http_response(c2)
        finally:
            p.stop()
    assert emfile_injected
    assert start_failed
    assert not p._active_client_sockets
    assert not p._conn_threads


def test_proxy_stop_ignores_unstarted_conn_thread_and_joins_remaining():
    from google.cloud.managed_spark_connect.client import proxy

    p = proxy.ManagedSparkSessionProxy(0, "h")
    p.start()
    unstarted = threading.Thread(target=lambda: None)
    client_sock, server_sock = socket.socketpair()
    worker_started = threading.Event()
    worker_done = threading.Event()

    def worker():
        worker_started.set()
        try:
            server_sock.recv(1)
        except OSError:
            pass
        time.sleep(0.05)
        worker_done.set()

    running = threading.Thread(target=worker, daemon=True)
    running.start()
    assert worker_started.wait(timeout=2)
    with p._conn_lock:
        p._active_client_sockets.add(server_sock)
        p._conn_threads.add(unstarted)
        p._conn_threads.add(running)
    try:
        p.stop()
    finally:
        client_sock.close()
        server_sock.close()
    assert worker_done.is_set()
    assert not running.is_alive()
    assert not p._accept_thread.is_alive()


def test_proxy_start_propagates_bind_error_without_hanging():
    from google.cloud.managed_spark_connect.client import proxy

    p = proxy.ManagedSparkSessionProxy(0, "h")
    with mock.patch.object(
        proxy.socket, "create_server", side_effect=OSError("address in use")
    ):
        with pytest.raises(OSError, match="address in use"):
            p.start()
    assert not p._accept_thread.is_alive()
    p.stop()


def test_prefixed_socket_small_buf_drain_and_delegation():
    from google.cloud.managed_spark_connect.client import proxy

    client, server = socket.socketpair()
    with client, server:
        server.settimeout(7.5)
        prefixed = proxy._PrefixedSocket(server, b"abcdef")
        assert prefixed.gettimeout() == 7.5
        assert prefixed.recv(2) == b"ab"
        assert prefixed.recv(3) == b"cde"
        assert prefixed.recv(10) == b"f"
        client.sendall(b"live-data")
        assert prefixed.recv(1024) == b"live-data"


def test_forward_connection_preserves_pipelined_bytes_and_returns_502_on_ws_error():
    from google.cloud.managed_spark_connect.client import proxy

    auth_header = _test_proxy_auth("pipelined-secret")

    # 1. Backend bridge failure sends 502 Bad Gateway.
    client_err, proxy_err = socket.socketpair()
    with client_err, proxy_err:
        with mock.patch.object(
            proxy, "connect_tcp_bridge", side_effect=OSError("no route")
        ):
            _send_connect(client_err, auth_header)
            with pytest.raises(OSError, match="no route"):
                proxy.forward_connection(
                    1,
                    proxy_err,
                    ("127.0.0.1", 1),
                    "h",
                    expected_proxy_auth=auth_header,
                )
        client_err.settimeout(2)
        assert _recv_http_response(client_err) == proxy._HTTP_502_RESPONSE

    # 2. Pipelined bytes after CONNECT are forwarded intact, then live reads flow.
    client, proxy_side = socket.socketpair()
    bridge_side, backend = socket.socketpair()

    class FakeWs:

        def __enter__(self):
            return self

        def __exit__(self, *args):
            bridge_side.close()
            return False

        def recv(self, timeout=None):
            data = bridge_side.recv(1024)
            if not data:
                raise ConnectionError("closed")
            return data.hex()

        def send(self, msg):
            bridge_side.sendall(bytes.fromhex(msg))

        def close(self):
            bridge_side.close()

    with mock.patch.object(proxy, "connect_tcp_bridge", return_value=FakeWs()):
        t = threading.Thread(
            target=proxy.forward_connection,
            args=[1, proxy_side, ("127.0.0.1", 1), "h"],
            kwargs={"expected_proxy_auth": auth_header},
            daemon=True,
        )
        t.start()
        pipelined = (
            f"CONNECT {proxy._HTTP_CONNECT_TARGET} HTTP/1.1\r\n"
            f"Proxy-Authorization: {auth_header}\r\n"
            "\r\n"
        ).encode("ascii") + b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
        client.sendall(pipelined)
        assert _recv_http_response(client) == proxy._HTTP_200_RESPONSE
        assert backend.recv(1024) == b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
        client.sendall(b"after-preface")
        assert backend.recv(1024) == b"after-preface"
        client.close()
        backend.close()
        t.join(timeout=5)
        assert not t.is_alive()


def test_proxied_channel_passes_connect_auth_options_and_clears_env_token(
    monkeypatch,
):
    from google.cloud.managed_spark_connect.client import core

    expected_opts = [
        ("grpc.enable_http_proxy", 0),
        ("grpc.address_http_proxy_enabled_addresses", ""),
        (
            "grpc.http_connect_server",
            "managed-spark-connect-proxy.invalid:443",
        ),
        ("grpc.http_connect_headers", "Proxy-Authorization:Basic bXNjOnNlYw=="),
    ]
    fake_ch = mock.Mock()
    with (
        mock.patch.object(core.proxy, "ManagedSparkSessionProxy") as proxy_cls,
        mock.patch.object(core, "DefaultChannelBuilder") as builder_cls,
    ):
        proxy_cls.return_value.port = 23456
        proxy_cls.return_value.grpc_channel_options.return_value = expected_opts
        builder_cls.return_value.toChannel.return_value = fake_ch

        ch = core.ProxiedChannel("example.com", None)

    assert ch._proxied_connect_url == "sc://127.0.0.1:23456"
    builder_cls.assert_called_once_with(
        "sc://127.0.0.1:23456", channelOptions=expected_opts
    )
    builder_cls.return_value.set.assert_called_once_with(
        core.ChannelBuilder.PARAM_TOKEN, None
    )

    # Real DefaultChannelBuilder clears ambient SPARK_CONNECT_AUTHENTICATE_TOKEN.
    monkeypatch.setenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", "unrelated-token")
    captured = {}
    real_to_channel = core.DefaultChannelBuilder.toChannel

    def spy_to_channel(self):
        captured["token"] = self.token
        captured["secure"] = self.secure
        return real_to_channel(self)

    with mock.patch.object(
        core.DefaultChannelBuilder, "toChannel", spy_to_channel
    ):
        with core.ProxiedChannel("example.com", None):
            pass
    assert captured == {"token": None, "secure": False}

    # Failure in toChannel() stops the started proxy cleanly.
    with (
        mock.patch.object(core.proxy, "ManagedSparkSessionProxy") as proxy_cls2,
        mock.patch.object(
            core.DefaultChannelBuilder,
            "toChannel",
            side_effect=RuntimeError("boom"),
        ),
    ):
        proxy_cls2.return_value.port = 23457
        proxy_cls2.return_value.grpc_channel_options.return_value = (
            expected_opts
        )
        with pytest.raises(RuntimeError, match="boom"):
            core.ProxiedChannel("example.com", None)
    proxy_cls2.return_value.stop.assert_called_once_with()


def test_proxy_end_to_end_grpc_auth_adversarial_env_and_unauthorized_rejection(
    monkeypatch,
):
    """End-to-end gRPC through ProxiedChannel works under adversarial proxy env
    vars and reconnects, while an unauthenticated or wrong-secret local gRPC
    client is rejected without ever touching ADC or the upstream WebSocket."""
    from concurrent import futures
    import grpc
    from pyspark.sql.connect import proto
    from pyspark.sql.connect.proto import base_pb2_grpc
    import websockets.sync.client as websocketclient
    import websockets.sync.server as websocketserver

    from google.cloud.managed_spark_connect.client import core, proxy

    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("https_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("grpc_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setenv("no_grpc_proxy", "*")
    monkeypatch.setenv("GRPC_ADDRESS_HTTP_PROXY", "127.0.0.1:1")
    monkeypatch.setenv(
        "GRPC_ADDRESS_HTTP_PROXY_ENABLED_ADDRESSES", "127.0.0.1/32"
    )
    monkeypatch.setenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", "unrelated-token")

    class EchoConfigService(base_pb2_grpc.SparkConnectServiceServicer):

        def Config(self, request, context):
            return proto.ConfigResponse(session_id=request.session_id)

    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    base_pb2_grpc.add_SparkConnectServiceServicer_to_server(
        EchoConfigService(), grpc_server
    )
    grpc_port = grpc_server.add_insecure_port("127.0.0.1:0")
    grpc_server.start()

    active_ws = []

    def handle_ws(ws_conn):
        active_ws.append(ws_conn)
        backend = socket.create_connection(("127.0.0.1", grpc_port))
        backend.settimeout(0.5)
        stop_ev = threading.Event()

        def ws_to_tcp():
            try:
                while not stop_ev.is_set():
                    try:
                        msg = ws_conn.recv(timeout=0.5)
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

    ws_server = websocketserver.serve(handle_ws, "127.0.0.1", 0)
    ws_port = ws_server.socket.getsockname()[1]
    ws_thread = threading.Thread(target=ws_server.serve_forever, daemon=True)
    ws_thread.start()

    real_ws_connect = websocketclient.connect
    ws_connect_supports_proxy = (
        "proxy" in inspect.signature(real_ws_connect).parameters
    )
    ws_connect_calls = []

    def local_ws_connect(uri, **kwargs):
        ws_connect_calls.append(uri)
        if ws_connect_supports_proxy:
            kwargs.setdefault("proxy", None)
        return real_ws_connect(
            uri.replace("wss://", "ws://", 1),
            **kwargs,
        )

    creds = mock.Mock(token="client-adc-token", valid=True)

    try:
        with (
            mock.patch.object(
                proxy.googleauth, "default", return_value=(creds, "proj")
            ),
            mock.patch.object(
                proxy.websocketclient, "connect", side_effect=local_ws_connect
            ),
        ):
            with core.ProxiedChannel(
                f"127.0.0.1:{ws_port}", is_active_callback=lambda: True
            ) as ch:
                stub = base_pb2_grpc.SparkConnectServiceStub(ch)
                resp = stub.Config(
                    proto.ConfigRequest(session_id="client-session"), timeout=5
                )
                assert resp.session_id == "client-session"
                ws_calls_before_unauth = len(ws_connect_calls)
                assert ws_calls_before_unauth == 1

                # Direct unauthenticated gRPC channel without HTTP CONNECT.
                with grpc.insecure_channel(
                    f"127.0.0.1:{ch._proxy.port}",
                    options=[
                        ("grpc.enable_http_proxy", 0),
                        ("grpc.address_http_proxy_enabled_addresses", ""),
                    ],
                ) as unauth_ch:
                    unauth_stub = base_pb2_grpc.SparkConnectServiceStub(
                        unauth_ch
                    )
                    with pytest.raises(grpc.RpcError) as exc_info:
                        unauth_stub.Config(
                            proto.ConfigRequest(session_id="unauth-1"),
                            timeout=2,
                        )
                    assert exc_info.value.code() in (
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                    )

                # HTTP CONNECT with wrong Proxy-Authorization secret.
                wrong_auth = _test_proxy_auth("wrong-secret")
                with grpc.insecure_channel(
                    f"127.0.0.1:{ch._proxy.port}",
                    options=[
                        ("grpc.enable_http_proxy", 0),
                        ("grpc.address_http_proxy_enabled_addresses", ""),
                        (
                            "grpc.http_connect_server",
                            proxy._HTTP_CONNECT_TARGET,
                        ),
                        (
                            "grpc.http_connect_headers",
                            f"Proxy-Authorization:{wrong_auth}",
                        ),
                    ],
                ) as wrong_ch:
                    wrong_stub = base_pb2_grpc.SparkConnectServiceStub(wrong_ch)
                    with pytest.raises(grpc.RpcError) as exc_info2:
                        wrong_stub.Config(
                            proto.ConfigRequest(session_id="unauth-2"),
                            timeout=2,
                        )
                    assert exc_info2.value.code() in (
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                    )

                # Neither unauthenticated client triggered an upstream WebSocket.
                assert len(ws_connect_calls) == ws_calls_before_unauth

                # Drop the backend WebSocket and verify transparent reconnect.
                active_ws[-1].close()
                resp2 = None
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    try:
                        resp2 = stub.Config(
                            proto.ConfigRequest(session_id="client-reconnect"),
                            timeout=2,
                        )
                        break
                    except grpc.RpcError:
                        time.sleep(0.05)
                assert resp2 is not None
                assert resp2.session_id == "client-reconnect"
                assert len(ws_connect_calls) >= 2
    finally:
        ws_server.shutdown()
        ws_thread.join(timeout=3)
        grpc_server.stop(grace=1)
