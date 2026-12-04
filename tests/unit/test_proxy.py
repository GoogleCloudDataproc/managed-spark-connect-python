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


# Nonzero waits make each test take seconds, while the zero waits still
# exercise every combination of socket timeouts, so only the zero waits are in
# the smoke tests.
_WAITS = [
    0,
    pytest.param(0.1, marks=pytest.mark.slow),
    pytest.param(0.2, marks=pytest.mark.slow),
]


@pytest.fixture(params=_WAITS)
def backend_wait(request):
    return request.param


@pytest.fixture(params=[None, 0.1])
def incoming_socket_timeout(request):
    return request.param


@pytest.fixture(params=_WAITS)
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
        with socket.create_connection(server_socket.getsockname()) as conn:
            yield conn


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
        with socket.create_connection(server_socket.getsockname()) as conn:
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
# Instrumentation of the proxy (no network)
# --------------------------------------------------------------------------


def _spans(inst, name):
    return [
        r for r in inst.records if r["type"] == "span" and r["name"] == name
    ]


def test_connect_sockets_counts_traffic():
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    client, proxy_side = socket.socketpair()
    bridge_side, backend = socket.socketpair()
    span = inst.recorder.start_span("proxy.connection", conn=1)
    t = threading.Thread(
        target=connect_sockets,
        args=[1, proxy_side, bridge_side, span],
        daemon=True,
    )
    t.start()
    client.sendall(b"hello")
    assert backend.recv(1024) == b"hello"
    backend.sendall(b"world!!")
    assert client.recv(1024) == b"world!!"
    client.close()
    backend.close()
    t.join(timeout=5)
    assert not t.is_alive()
    span.end()
    (rec,) = _spans(inst, "proxy.connection")
    assert rec["attrs"] == {
        "conn": 1,
        "bytes_out": 5,
        "frames_out": 1,
        "bytes_in": 7,
        "frames_in": 1,
    }


def test_connect_tcp_bridge_spans():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    creds = mock.Mock(token="tok", valid=False)
    with (
        mock.patch.object(
            proxy.googleauth, "default", return_value=(creds, None)
        ),
        mock.patch.object(proxy.websocketclient, "connect") as connect,
    ):
        ws = proxy.connect_tcp_bridge("backend.example.com", inst.recorder, 3)
    assert ws is connect.return_value
    creds.refresh.assert_called_once()
    (parent,) = _spans(inst, "proxy.ws_connect")
    assert parent["attrs"] == {"conn": 3, "host": "backend.example.com"}
    for name in ("auth.default", "auth.refresh", "ws.handshake"):
        (child,) = _spans(inst, name)
        assert child["parent_id"] == parent["span_id"]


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


def test_forward_connection_ends_span_on_failure():
    import time
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    conn = mock.MagicMock()
    accepted = (time.perf_counter_ns() - 5_000_000, time.time_ns())
    with (
        mock.patch.object(
            proxy, "authenticate_connect_handshake", return_value=b""
        ),
        mock.patch.object(
            proxy, "connect_tcp_bridge", side_effect=OSError("no route")
        ),
    ):
        with pytest.raises(OSError):
            proxy.forward_connection(
                1,
                conn,
                ("127.0.0.1", 1),
                "h",
                inst.recorder,
                accepted,
                expected_proxy_auth=_test_proxy_auth(),
            )
    conn.sendall.assert_called_once_with(proxy._HTTP_502_RESPONSE)
    (rec,) = _spans(inst, "proxy.connection")
    assert rec["status"] == "error"
    assert rec["error"]["type"] == "OSError"
    assert rec["attrs"]["conn"] == 1
    assert rec["start_mono_ns"] == accepted[0]
    assert rec["duration_ns"] >= 5_000_000


def test_bridged_socket_close_abrupt_closes_underlying_ws_socket():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    ws_conn = mock.Mock()
    b_sock = proxy.bridged_socket(ws_conn)

    b_sock.close_abrupt()

    assert ws_conn.method_calls == [mock.call.close_socket(), mock.call.close()]


def test_bridged_socket_close_abrupt_ignores_errors():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    ws_conn = mock.Mock()
    ws_conn.close_socket.side_effect = OSError("already closed")
    ws_conn.close.side_effect = RuntimeError("closing")

    assert proxy.bridged_socket(ws_conn).close_abrupt() is None
    ws_conn.close.assert_called_once_with()


def test_forward_connection_nests_ws_connect_and_counts():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    client, proxy_side = socket.socketpair()
    bridge_side, backend = socket.socketpair()
    creds = mock.Mock(token="tok")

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

    auth_header = _test_proxy_auth()
    with (
        mock.patch.object(
            proxy.googleauth, "default", return_value=(creds, None)
        ),
        mock.patch.object(
            proxy.websocketclient, "connect", return_value=FakeWs()
        ),
    ):
        t = threading.Thread(
            target=proxy.forward_connection,
            args=[2, proxy_side, ("127.0.0.1", 1), "h", inst.recorder],
            kwargs={"expected_proxy_auth": auth_header},
            daemon=True,
        )
        t.start()
        _send_connect(client, auth_header)
        assert _recv_http_response(client) == proxy._HTTP_200_RESPONSE
        client.sendall(b"ping")
        assert backend.recv(1024) == b"ping"
        backend.sendall(b"pong!")
        assert client.recv(1024) == b"pong!"
        client.close()
        backend.close()
        t.join(timeout=5)
        assert not t.is_alive()

    (conn_span,) = _spans(inst, "proxy.connection")
    (auth_span,) = _spans(inst, "proxy.auth")
    (ws,) = _spans(inst, "proxy.ws_connect")
    assert auth_span["parent_id"] == conn_span["span_id"]
    assert auth_span["attrs"] == {"conn": 2}
    assert ws["parent_id"] == conn_span["span_id"]
    assert _spans(inst, "auth.default")[0]["parent_id"] == ws["span_id"]
    assert conn_span["thread"] == auth_span["thread"] == ws["thread"] == t.name
    assert conn_span["attrs"] == {
        "conn": 2,
        "bytes_out": 4,
        "frames_out": 1,
        "bytes_in": 5,
        "frames_in": 1,
    }


def test_proxy_start_span():
    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    p = proxy.ManagedSparkSessionProxy(0, "h", recorder=inst.recorder)
    p.start()
    p.stop()
    (rec,) = _spans(inst, "proxy.start")
    assert rec["attrs"]["port"] == p.port > 0


def test_recv_buffer_size_is_64_kib():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    assert proxy.RECV_BUFFER_SIZE == 65536

    payload = b"x" * 32768
    recv_sizes = []
    chunks = [payload, b""]

    class FakeFromSock:

        def recv(self, buf_size):
            recv_sizes.append(buf_size)
            return chunks.pop(0)

    to_sock = mock.Mock()
    stats = proxy._DirectionStats()
    proxy.forward_bytes("test-64k", FakeFromSock(), to_sock, stats)

    assert recv_sizes == [65536, 65536]
    to_sock.send.assert_called_once_with(payload)
    to_sock.close.assert_called_once_with()
    assert stats.bytes == 32768
    assert stats.frames == 1


def test_forward_bytes_partial_send_loop_continuation():
    from google.cloud.managed_spark_connect.client import proxy

    payload = b"0123456789" * 1500
    assert len(payload) == 15000
    chunks = [payload, b""]

    class FakeFromSock:

        def recv(self, buf_size):
            return chunks.pop(0)

    class PartialToSock:

        def __init__(self, max_chunk=1000):
            self.max_chunk = max_chunk
            self.received = bytearray()
            self.send_calls = 0
            self.closed = False

        def send(self, bs):
            self.send_calls += 1
            n = min(len(bs), self.max_chunk)
            self.received.extend(bs[:n])
            return n

        def close(self):
            self.closed = True

    to_sock = PartialToSock(max_chunk=1000)
    stats = proxy._DirectionStats()
    proxy.forward_bytes("test-partial", FakeFromSock(), to_sock, stats)

    assert to_sock.closed
    assert to_sock.send_calls == 15
    assert bytes(to_sock.received) == payload
    assert stats.bytes == len(payload)
    assert stats.frames == 1


def test_forward_bytes_partial_send_resets_timeout_attempts():
    from google.cloud.managed_spark_connect.client import proxy

    payload = b"abcdefghij" * 100
    chunks = [payload, b""]

    class FakeFromSock:

        def recv(self, buf_size):
            return chunks.pop(0)

    class FlakyPartialToSock:

        def __init__(self):
            self.received = bytearray()
            self.step = 0
            self.closed = False

        def send(self, bs):
            self.step += 1
            if self.step % 6 != 0:
                raise TimeoutError("simulated send timeout")
            n = min(len(bs), 250)
            self.received.extend(bs[:n])
            return n

        def close(self):
            self.closed = True

    to_sock = FlakyPartialToSock()
    stats = proxy._DirectionStats()
    proxy.forward_bytes("test-flaky-partial", FakeFromSock(), to_sock, stats)

    assert to_sock.closed
    assert bytes(to_sock.received) == payload
    assert stats.bytes == len(payload)
    assert stats.frames == 1


def test_forward_bytes_bridged_socket_send_returns_byte_count():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    ws_conn = mock.Mock()
    b_sock = proxy.bridged_socket(ws_conn)
    assert b_sock.send(b"\xde\xad\xbe\xef") == 4
    ws_conn.send.assert_called_once_with("deadbeef")
    ws_conn.reset_mock()

    chunks = [b"\xde\xad\xbe\xef", b""]

    class FakeFromSock:

        def recv(self, buf_size):
            return chunks.pop(0)

    proxy.forward_bytes("test-bridged", FakeFromSock(), b_sock)
    ws_conn.send.assert_called_once_with("deadbeef")
    ws_conn.close.assert_called_once_with()


def test_forward_bytes_zero_send_closes_both_sockets_and_skips_stats():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    from_sock = mock.Mock()
    from_sock.recv.return_value = b"payload"
    to_sock = mock.Mock()
    to_sock.send.return_value = 0
    stats = proxy._DirectionStats()

    proxy.forward_bytes("test-zero-send", from_sock, to_sock, stats)

    to_sock.close.assert_called_once_with()
    from_sock.close.assert_called_once_with()
    assert stats.bytes == 0
    assert stats.frames == 0


def test_forward_bytes_mid_write_error_closes_both_sockets_and_skips_stats():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    from_sock = mock.Mock()
    from_sock.recv.return_value = b"0123456789"
    to_sock = mock.Mock()
    to_sock.send.side_effect = [5, BrokenPipeError("pipe closed")]
    stats = proxy._DirectionStats()

    proxy.forward_bytes("test-broken-pipe", from_sock, to_sock, stats)

    assert to_sock.send.call_count == 2
    to_sock.close.assert_called_once_with()
    from_sock.close.assert_called_once_with()
    assert stats.bytes == 0
    assert stats.frames == 0


def test_forward_bytes_ten_timeout_exhaustion_closes_both_sockets():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    from_sock = mock.Mock()
    from_sock.recv.return_value = b"payload"
    to_sock = mock.Mock()
    to_sock.send.side_effect = TimeoutError("timed out")
    stats = proxy._DirectionStats()

    proxy.forward_bytes("test-10-timeouts", from_sock, to_sock, stats)

    assert to_sock.send.call_count == 10
    to_sock.close.assert_called_once_with()
    from_sock.close.assert_called_once_with()
    assert stats.bytes == 0
    assert stats.frames == 0


def test_connect_tcp_bridge_disables_compression_and_sets_max_size():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    creds = mock.Mock(token="tok-123")
    with (
        mock.patch.object(
            proxy.googleauth, "default", return_value=(creds, None)
        ),
        mock.patch.object(proxy.websocketclient, "connect") as mock_ws_connect,
    ):
        ws = proxy.connect_tcp_bridge("backend.example.com")

    assert ws is mock_ws_connect.return_value
    mock_ws_connect.assert_called_once()
    (url,) = mock_ws_connect.call_args.args
    kwargs = mock_ws_connect.call_args.kwargs
    assert url == (
        "wss://backend.example.com/tcp-over-websocket-bridge/35218cb7-1201-4940-89e8-48d8f03fed96"
    )
    assert kwargs["additional_headers"] == {"Authorization": "Bearer tok-123"}
    assert kwargs["compression"] is None
    assert kwargs["max_size"] == proxy.MAX_WS_MESSAGE_SIZE


def test_connect_tcp_bridge_unbounded_queue_and_ping_timeout_config():
    """A config snapshot, not a behavioural test: a slow consumer must not
    block the websocket reader (``max_queue=None``), late PONGs are
    tolerated for 60 s, and closing a broken backend waits at most 3 s."""
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    creds = mock.Mock(token="tok-slow")
    with (
        mock.patch.object(
            proxy.googleauth, "default", return_value=(creds, None)
        ),
        mock.patch.object(proxy.websocketclient, "connect") as mock_ws_connect,
    ):
        proxy.connect_tcp_bridge("backend.example.com")

    kwargs = mock_ws_connect.call_args.kwargs
    assert kwargs["max_queue"] is None
    assert kwargs["ping_timeout"] == 60
    assert kwargs["close_timeout"] == 3


def test_forward_bytes_shuts_down_before_close_on_eof_and_error():
    from google.cloud.managed_spark_connect.client import proxy

    class RecordingSock:

        def __init__(self, recv_items=()):
            self.recv_items = list(recv_items)
            self.events = []

        def recv(self, _buf_size):
            item = self.recv_items.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item

        def shutdown(self, how):
            self.events.append(("shutdown", how))

        def close(self):
            self.events.append("close")

    shut_then_close = [("shutdown", socket.SHUT_RDWR), "close"]

    # Clean EOF and an error on from_sock both shut down, then close, each
    # socket. The order across the two sockets doesn't matter.
    for first_recv in (b"", ConnectionResetError("rst")):
        from_sock = RecordingSock([first_recv])
        to_sock = RecordingSock()
        proxy.forward_bytes("test", from_sock, to_sock)
        assert to_sock.events == shut_then_close
        assert from_sock.events == shut_then_close


def test_failed_connections_warn_once_until_one_succeeds(caplog):
    import logging
    from unittest import mock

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
        p._handle_connection(1, mock.Mock(), None, None)
        p._handle_connection(2, mock.Mock(), None, None)
        assert levels() == [logging.WARNING, logging.DEBUG]

        p._handle_connection(3, mock.Mock(), None, None)  # Succeeds.
        failures[:] = ["503"]
        p._handle_connection(4, mock.Mock(), None, None)
        assert levels() == [logging.WARNING]


def test_managed_spark_session_proxy_context_manager_exits_cleanly():
    from google.cloud.managed_spark_connect.client import proxy

    with proxy.managed_spark_session_proxy(0, "h") as p:
        assert p.port > 0


def test_connect_tcp_bridge_loopback_no_deflate_extension():
    from unittest import mock

    import websockets.sync.client as websocketclient
    import websockets.sync.server as websocketserver

    from google.cloud.managed_spark_connect.client import proxy

    creds = mock.Mock(token="tok-loopback")
    server_extensions = []
    real_connect = websocketclient.connect

    def handle_ws(ws_conn):
        server_extensions.append(
            [type(ext).__name__ for ext in (ws_conn.protocol.extensions or [])]
        )
        msg = ws_conn.recv(timeout=10)
        ws_conn.send(msg)

    ws_server = websocketserver.serve(handle_ws, "127.0.0.1", 0)
    ws_port = ws_server.socket.getsockname()[1]
    t = threading.Thread(target=ws_server.serve_forever, daemon=True)
    t.start()

    def local_connect(uri, **kwargs):
        return real_connect(
            uri.replace("wss://", "ws://", 1),
            proxy=None,
            **kwargs,
        )

    try:
        with (
            mock.patch.object(
                proxy.googleauth, "default", return_value=(creds, None)
            ),
            mock.patch.object(
                proxy.websocketclient, "connect", new=local_connect
            ),
        ):
            with proxy.connect_tcp_bridge(f"127.0.0.1:{ws_port}") as ws_conn:
                assert (ws_conn.protocol.extensions or []) == []
                b_sock = proxy.bridged_socket(ws_conn)
                b_sock.send(b"hello-no-deflate")
                assert b_sock.recv(65536) == b"hello-no-deflate"
        assert server_extensions == [[]]
    finally:
        ws_server.shutdown()
        t.join(timeout=2)


def test_forward_connection_sets_tcp_nodelay():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    conn = mock.MagicMock()
    ws_cm = mock.MagicMock()
    with (
        mock.patch.object(
            proxy, "authenticate_connect_handshake", return_value=b""
        ),
        mock.patch.object(proxy, "connect_tcp_bridge", return_value=ws_cm),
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


def test_forward_connection_ignores_tcp_nodelay_oserror():
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    conn = mock.MagicMock()
    conn.setsockopt.side_effect = OSError("not a TCP socket")
    ws_cm = mock.MagicMock()
    with (
        mock.patch.object(
            proxy, "authenticate_connect_handshake", return_value=b""
        ),
        mock.patch.object(proxy, "connect_tcp_bridge", return_value=ws_cm),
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
    from unittest import mock

    from google.cloud.managed_spark_connect.client import proxy

    accepted_nodelay = []
    done = threading.Event()

    def fake_connect_sockets(
        conn_number, conn, backend_socket, span=None, recorder=None
    ):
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


class _RecordingRecorder:
    enabled = True

    def __init__(self):
        self.events = []

    def event(self, name, **attrs):
        self.events.append((name, attrs))


def _forward_scripted_server_stream(
    monkeypatch, steps, proxy_inst, limit_s, wrap=None
):
    """Run forward_bytes server-to-client from a scripted WebSocket.

    The source is a real :class:`bridged_socket` carrying ``proxy_inst``'s
    ``waiting_since`` (as forward_connection builds it), optionally wrapped
    by ``wrap``. Each step is ``(kind, at_s, *actions)``: the next WebSocket
    ``recv()`` moves the fake monotonic clock to ``at_s``, runs ``actions``
    and then either times out (``"timeout"``, a routine poll) or returns a
    frame (``"frame"``). Once the script runs out, ``recv()`` fails.

    Returns ``(silence_cut_events, steps_left)``.
    """
    from google.cloud.managed_spark_connect.client import proxy

    clock = [0.0]
    monkeypatch.setattr(proxy.time, "monotonic", lambda: clock[0])
    if limit_s is None:
        monkeypatch.delenv(
            "MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S", raising=False
        )
    else:
        monkeypatch.setenv("MANAGED_SPARK_CONNECT_WS_SILENCE_LIMIT_S", limit_s)
    remaining = list(steps)

    class ScriptedWebSocket:

        def recv(self, timeout=None):
            if not remaining:
                raise ConnectionError("script ended")
            kind, at_s, *actions = remaining.pop(0)
            clock[0] = at_s
            for action in actions:
                action()
            if kind == "timeout":
                raise TimeoutError("timed out")
            return b"frame".hex()

        def close(self):
            pass

    class ToSock:

        def send(self, bs):
            return len(bs)

        def close(self):
            pass

    from_sock = proxy.bridged_socket(
        ScriptedWebSocket(),
        waiting_since=(
            proxy_inst.waiting_since if proxy_inst is not None else None
        ),
    )
    if wrap is not None:
        from_sock = wrap(from_sock)
    recorder = _RecordingRecorder()
    proxy.forward_bytes(
        "test",
        from_sock,
        ToSock(),
        recorder=recorder,
        conn=7,
        direction=proxy.SERVER_TO_CLIENT,
    )
    cuts = [
        attrs for name, attrs in recorder.events if name == "proxy.silence_cut"
    ]
    return cuts, remaining


def _new_proxy():
    from google.cloud.managed_spark_connect.client import proxy

    return proxy.ManagedSparkSessionProxy(0, "unused")


class _Waiter:
    """One consumer waiting in next() on a result stream, as script actions."""

    def __init__(self, p):
        self._proxy = p
        self._token = None

    def begin(self):
        self._token = self._proxy.begin_wait()

    def end(self):
        self._proxy.end_wait(self._token)


def test_silence_cut_while_a_consumer_waits(monkeypatch):
    p = _new_proxy()
    w = _Waiter(p)
    steps = [
        ("timeout", 60.0, w.begin),  # The consumer starts waiting.
        ("timeout", 300.0),
        ("timeout", 360.0),  # 300 s of silence while it waits: cut.
        ("timeout", 420.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == [("timeout", 420.0)]


def test_silence_no_cut_without_a_waiting_consumer(monkeypatch):
    # E.g. a long unary RPC, or a held toLocalIterator() whose server is
    # blocked by flow control: nobody is waiting on a result stream.
    p = _new_proxy()
    steps = [("timeout", 400.0), ("timeout", 800.0), ("frame", 850.0)]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == []
    assert remaining == []


def test_silence_before_the_wait_not_counted(monkeypatch):
    p = _new_proxy()
    w = _Waiter(p)
    steps = [
        ("timeout", 400.0),  # Idle, nobody waiting.
        ("timeout", 460.0, w.begin),  # The consumer starts waiting.
        ("timeout", 700.0),  # 240 s since then: no cut.
        ("timeout", 760.0),  # 300 s: cut.
        ("timeout", 820.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == [("timeout", 820.0)]


def test_silence_received_frame_resets_timer(monkeypatch):
    p = _new_proxy()
    w = _Waiter(p)
    steps = [
        ("timeout", 60.0, w.begin),
        ("frame", 200.0),
        ("timeout", 440.0),  # 240 s since the frame: no cut.
        ("timeout", 500.0),  # 300 s: cut.
        ("timeout", 560.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == [("timeout", 560.0)]


def test_silence_ended_wait_disarms_timer(monkeypatch):
    p = _new_proxy()
    first, second = _Waiter(p), _Waiter(p)
    steps = [
        ("timeout", 60.0, first.begin),
        ("timeout", 120.0, first.end),  # next() returned: disarmed.
        ("timeout", 330.0, second.begin),  # Next wait: re-armed here.
        ("timeout", 600.0),  # 270 s: no cut.
        ("timeout", 630.0),  # 300 s: cut.
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == []


def test_silence_counts_from_the_oldest_wait(monkeypatch):
    p = _new_proxy()
    first, second = _Waiter(p), _Waiter(p)
    steps = [
        ("timeout", 60.0, first.begin),
        ("timeout", 300.0, second.begin),  # A later wait doesn't reset it.
        ("timeout", 360.0),  # 300 s since the first wait: cut.
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300"
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == []


def test_silence_env_0_disables(monkeypatch):
    p = _new_proxy()
    w = _Waiter(p)
    steps = [("timeout", 60.0, w.begin), ("timeout", 1000.0)]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "0"
    )
    assert cuts == []
    assert remaining == []


def test_silence_cut_through_wrapper_that_delegates_attributes(monkeypatch):
    # A wrapper around the backend socket (like a fault-injection bridge)
    # that forwards unknown attributes keeps the cut armed.
    class DelegatingWrapper:

        def __init__(self, inner):
            self._inner = inner

        def recv(self, buff_size):
            return self._inner.recv(buff_size)

        def close(self):
            return self._inner.close()

        def __getattr__(self, name):
            return getattr(self._inner, name)

    p = _new_proxy()
    w = _Waiter(p)
    steps = [
        ("timeout", 60.0, w.begin),
        ("timeout", 360.0),
        ("timeout", 420.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, "300", wrap=DelegatingWrapper
    )
    assert cuts == [{"conn": 7, "silent_s": 300.0}]
    assert remaining == [("timeout", 420.0)]


def test_silence_no_cut_without_waiting_since_source(monkeypatch):
    steps = [("timeout", 60.0), ("timeout", 1000.0)]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, None, "300"
    )
    assert cuts == []
    assert remaining == []


def test_default_silence_limit_cuts_before_spark_detached_timeout(monkeypatch):
    """Default limit (150 s + 60 s poll <= 210 s) cuts before 300 s timeout."""
    from google.cloud.managed_spark_connect.client import proxy

    assert proxy._DEFAULT_SILENCE_LIMIT_S > 120.0
    assert proxy._DEFAULT_SILENCE_LIMIT_S + proxy.WS_RECV_TIMEOUT_S < 300.0

    p = _new_proxy()
    w = _Waiter(p)
    steps = [
        ("timeout", 60.0, w.begin),
        ("timeout", 120.0),  # 60 s silent: still below 150 s.
        ("timeout", 180.0),  # 120 s silent: still below 150 s.
        ("timeout", 240.0),  # 180 s silent (>= 150 s, < 300 s): cut!
        ("timeout", 300.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, None
    )
    assert cuts == [{"conn": 7, "silent_s": 180.0}]
    assert remaining == [("timeout", 300.0)]


def test_default_silence_limit_preserves_silent_120s_rotation_and_cuts_mid_poll(
    monkeypatch,
):
    """Healthy 120 s idle rotation is preserved; worst-case mid-poll cuts < 300 s."""
    p = _new_proxy()
    w = _Waiter(p)
    # 1. A non-progress command stays completely silent for 120 s before its
    #    stream rotation frame arrives: must NOT cut under the 150 s default.
    healthy_steps = [
        ("timeout", 0.0, w.begin),
        ("timeout", 60.0),
        ("timeout", 120.0),
        ("frame", 120.1, w.end),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, healthy_steps, p, None
    )
    assert cuts == []
    assert remaining == []

    # 2. Worst-case mid-poll alignment: consumer begins waiting 30.1 s into a
    #    60 s poll, so poll 3 sees 149.9 s (< 150 s) and poll 4 cuts at 209.9 s
    #    (< 300 s server detachedTimeout).
    p2 = _new_proxy()
    w2 = _Waiter(p2)
    stall_steps = [
        ("timeout", 30.1, w2.begin),
        ("timeout", 60.0),  # 29.9 s silent.
        ("timeout", 120.0),  # 89.9 s silent.
        ("timeout", 180.0),  # 149.9 s silent (< 150 s: no cut yet).
        ("timeout", 240.0),  # 209.9 s silent (>= 150 s, < 300 s: cut!).
        ("timeout", 300.0),
    ]
    cuts2, remaining2 = _forward_scripted_server_stream(
        monkeypatch, stall_steps, p2, None
    )
    assert len(cuts2) == 1
    assert cuts2[0]["conn"] == 7
    assert cuts2[0]["silent_s"] == pytest.approx(209.9)
    assert remaining2 == [("timeout", 300.0)]


def test_default_silence_limit_cuts_wedged_stream_rotation(monkeypatch):
    """A lost 120 s stream rotation behind a live WS cuts before 5m eviction."""
    p = _new_proxy()
    w = _Waiter(p)
    # Tasks emit progress updates up to ~118 s, and the server rotates the
    # stream at 120 s (starting its 300 s detachedTimeout clock at ~120 s). If
    # the backend tunnel wedges while WS keepalive still answers pings, 60 s
    # recv polls fire at 178 s, 238 s, and 298 s: the 180 s cut at t=298 s
    # leaves ~122 s before the server's ~420 s abandonment sweep.
    steps = [
        ("frame", 2.0, w.begin),
        ("frame", 60.0),
        ("frame", 118.0),
        ("timeout", 178.0),  # 60 s since last frame.
        ("timeout", 238.0),  # 120 s since last frame.
        ("timeout", 298.0),  # 180 s since last frame (>= 150 s): cut!
        ("timeout", 358.0),
    ]
    cuts, remaining = _forward_scripted_server_stream(
        monkeypatch, steps, p, None
    )
    assert cuts == [{"conn": 7, "silent_s": 180.0}]
    assert remaining == [("timeout", 358.0)]


def test_forward_connection_gives_backend_socket_the_proxys_waits():
    from google.cloud.managed_spark_connect.client import proxy

    p = _new_proxy()
    backends = []

    def fake_connect_sockets(conn_number, conn, backend_socket, *args):
        backends.append(backend_socket)

    ws_cm = mock.MagicMock()
    with (
        mock.patch.object(
            proxy, "authenticate_connect_handshake", return_value=b""
        ),
        mock.patch.object(proxy, "connect_tcp_bridge", return_value=ws_cm),
        mock.patch.object(
            proxy, "connect_sockets", side_effect=fake_connect_sockets
        ),
    ):
        proxy.forward_connection(
            1,
            mock.MagicMock(),
            ("127.0.0.1", 1),
            "h",
            proxy_instance=p,
            expected_proxy_auth=p.proxy_authorization,
        )
    (backend,) = backends
    assert backend.waiting_since() is None
    token = p.begin_wait()
    assert backend.waiting_since() is not None
    p.end_wait(token)
    assert backend.waiting_since() is None


# --------------------------------------------------------------------------
# HTTP CONNECT local proxy authentication
# --------------------------------------------------------------------------


def test_proxy_generates_unique_256_bit_tokens_and_rejects_invalid_tokens():
    from google.cloud.managed_spark_connect.client import proxy

    assert not issubclass(proxy.ProxyAuthError, OSError)

    p1 = proxy.ManagedSparkSessionProxy(0, "h")
    p2 = proxy.ManagedSparkSessionProxy(0, "h")
    assert p1.proxy_authorization != p2.proxy_authorization
    assert p1.proxy_authorization.startswith("Basic ")
    assert len(p1._auth_token) >= 43  # 32 random bytes urlsafe base64

    opts = dict(p1.grpc_channel_options())
    assert opts["grpc.enable_http_proxy"] == 0
    assert opts["grpc.address_http_proxy_enabled_addresses"] == ""
    assert opts["grpc.http_connect_server"] == proxy._HTTP_CONNECT_TARGET
    assert (
        opts["grpc.http_connect_headers"]
        == f"Proxy-Authorization:{p1.proxy_authorization}"
    )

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


@pytest.mark.parametrize(
    "raw_request,expected_status,expected_reason",
    [
        # Raw HTTP/2 client connection preface (unauthenticated gRPC client)
        (
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
            b"405 Method Not Allowed",
            "bad_method",
        ),
        # GET request instead of CONNECT
        (
            b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
            b"405 Method Not Allowed",
            "bad_method",
        ),
        # CONNECT without Proxy-Authorization
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Host: managed-spark-connect-proxy.invalid:443\r\n\r\n",
            b"407 Proxy Authentication Required",
            "bad_auth",
        ),
        # CONNECT with wrong Proxy-Authorization
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic d3Jvbmc6dG9rZW4=\r\n\r\n",
            b"407 Proxy Authentication Required",
            "bad_auth",
        ),
        # CONNECT with wrong authority target
        (
            b"CONNECT evil.example:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "bad_target",
        ),
        # Invalid HTTP version
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/2.0\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "bad_version",
        ),
        # Malformed header without colon
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"BadHeaderLine\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # Whitespace before colon in header name (RFC 9110 §5.1)
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization : Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # Non-ASCII bytes in header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Bad: \xff\xfe\r\n\r\n",
            b"400 Bad Request",
            "non_ascii",
        ),
        # Bare LF inside header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # Bare CR inside header block
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # Obsolete header line folding (obs-fold)
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Foo: a\r\n"
            b" folded\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # Leading empty line before request line
        (
            b"\r\nCONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic bXNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # ASCII control character in header name / non-tchar delimiter
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Bad(Name): ok\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
        # ASCII NUL / CTL in header value
        (
            b"CONNECT managed-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Bad: foo\x00bar\r\n\r\n",
            b"400 Bad Request",
            "malformed",
        ),
    ],
)
def test_proxy_rejects_unauthenticated_and_malformed_requests_before_ws(
    raw_request, expected_status, expected_reason, caplog
):
    import logging

    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge,
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h", recorder=inst.recorder)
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
    auth_events = [
        r
        for r in inst.records
        if r["type"] == "event" and r["name"] == "proxy.auth_failed"
    ]
    assert len(auth_events) == 1
    assert auth_events[0]["attrs"]["reason"] == expected_reason
    # Ensure neither proxy secret nor attacker credentials leak into logs/events.
    records_str = repr(inst.records)
    for secret in (p._auth_token, p.proxy_authorization, "d3Jvbmc6dG9rZW4="):
        assert secret not in caplog.text
        assert secret not in records_str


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
        # Split right inside the terminating \r\n\r\n as well as mid-header.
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


def test_authenticate_rejects_duplicate_proxy_authorization():
    from google.cloud.managed_spark_connect.client import proxy

    expected = _test_proxy_auth("good-token")
    wrong = _test_proxy_auth("bad-token")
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


def test_authenticate_rejects_oversized_header_timeout_trickle_eof_and_rst():
    from google.cloud.managed_spark_connect.client import proxy

    expected = _test_proxy_auth("secret")

    # Oversized header (> 4 KiB without CRLFCRLF) -> 431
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

    # Slow-loris / idle client -> times out cleanly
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

    # Non-timeout socket OSError (e.g. TCP RST / ConnectionResetError) -> ProxyAuthError
    rst_sock = mock.MagicMock()
    rst_sock.recv.side_effect = ConnectionResetError("connection reset by peer")
    with pytest.raises(proxy.ProxyAuthError) as exc_rst:
        proxy.authenticate_connect_handshake(rst_sock, expected)
    assert exc_rst.value.code == "socket_error"


def test_proxy_rst_mid_handshake_does_not_poison_conn_failure_logged(caplog):
    import logging
    import struct

    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    inst = Instrumentation([InMemorySink()])
    with (
        caplog.at_level(logging.DEBUG, logger=proxy.__name__),
        mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge,
    ):
        p = proxy.ManagedSparkSessionProxy(0, "h", recorder=inst.recorder)
        p.start()
        try:
            s = socket.create_connection(("127.0.0.1", p.port))
            # SO_LINGER=(1, 0) causes close() to emit TCP RST immediately.
            s.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            s.sendall(b"CONNECT ")
            s.close()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                events = [
                    r
                    for r in inst.records
                    if r["type"] == "event" and r["name"] == "proxy.auth_failed"
                ]
                if events:
                    break
                time.sleep(0.02)
            assert len(events) == 1
            assert events[0]["attrs"]["reason"] in ("socket_error", "closed")
            assert p._conn_failure_logged is False
            assert not any(
                "Proxy connection" in rec.message for rec in caplog.records
            )
        finally:
            p.stop()
    connect_bridge.assert_not_called()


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


def test_proxy_caps_concurrent_pending_handshakes(monkeypatch):
    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    monkeypatch.setattr(proxy, "_MAX_CONCURRENT_HANDSHAKES", 2)
    inst = Instrumentation([InMemorySink()])
    p = proxy.ManagedSparkSessionProxy(0, "h", recorder=inst.recorder)
    p.start()
    held = []
    try:
        # Hold both handshake slots open with idle connections.
        for _ in range(2):
            c = socket.create_connection(("127.0.0.1", p.port))
            c.sendall(b"CONNECT ")
            held.append(c)
        # Wait until both connections are accepted and occupying slots.
        deadline = time.monotonic() + 3.0
        while p._conn_number < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert p._conn_number == 2

        # A 3rd concurrent handshake is rejected immediately without hanging.
        with socket.create_connection(("127.0.0.1", p.port)) as overflow:
            overflow.settimeout(2.0)
            assert overflow.recv(1024) == b""

        deadline = time.monotonic() + 3.0
        limit_events = []
        while time.monotonic() < deadline:
            limit_events = [
                r
                for r in inst.records
                if r["type"] == "event"
                and r["name"] == "proxy.auth_failed"
                and r["attrs"].get("reason") == "handshake_limit"
            ]
            if limit_events:
                break
            time.sleep(0.01)
        assert len(limit_events) == 1

        # Releasing the idle clients frees the slots for a real handshake.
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
            with socket.create_connection(("127.0.0.1", p.port)) as ok_client:
                ok_client.settimeout(3.0)
                _send_connect(ok_client, p.proxy_authorization)
                # Proves handshake succeeded and reached connect_tcp_bridge -> 502.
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
            # First real connection hits RuntimeError on Thread.start() and closes cleanly.
            with socket.create_connection(("127.0.0.1", p.port)) as c1:
                c1.settimeout(3.0)
                assert c1.recv(1024) == b""
            # Accept loop is still alive and serves the next authenticated connection
            # (reaches connect_tcp_bridge and returns 502 Bad Gateway over real TCP).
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


def test_prefixed_socket_small_buf_drain_and_timeout_event():
    from google.cloud.managed_spark_connect.client import proxy
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    # Small buf_size drains prefix across multiple recv() calls, then reads live socket.
    client, server = socket.socketpair()
    with client, server:
        prefixed = proxy._PrefixedSocket(server, b"abcdef")
        assert prefixed.recv(2) == b"ab"
        assert prefixed.recv(3) == b"cde"
        assert prefixed.recv(10) == b"f"
        client.sendall(b"live-data")
        assert prefixed.recv(1024) == b"live-data"

    # forward_bytes reports timeout_s (not None) when to_sock is _PrefixedSocket.
    inst = Instrumentation([InMemorySink()])

    class FakeFrom:

        def __init__(self):
            self._sent = False

        def recv(self, _n):
            if not self._sent:
                self._sent = True
                return b"payload"
            return b""

        def close(self):
            pass

    class FlakyTo:

        def __init__(self):
            self.attempts = 0

        def send(self, data):
            self.attempts += 1
            if self.attempts == 1:
                raise TimeoutError("timed out")
            return len(data)

        def gettimeout(self):
            return 7.5

        def close(self):
            pass

    prefixed_out = proxy._PrefixedSocket(FlakyTo(), b"leftover")
    proxy.forward_bytes(
        "t",
        FakeFrom(),
        prefixed_out,
        recorder=inst.recorder,
        conn=4,
        direction=proxy.SERVER_TO_CLIENT,
    )
    timeout_events = [
        r
        for r in inst.records
        if r["type"] == "event" and r["name"] == "proxy.socket_timeout"
    ]
    assert len(timeout_events) == 1
    assert timeout_events[0]["attrs"]["timeout_s"] == 7.5


def test_forward_connection_preserves_pipelined_bytes_after_connect():
    from google.cloud.managed_spark_connect.client import proxy

    client, proxy_side = socket.socketpair()
    bridge_side, backend = socket.socketpair()
    auth_header = _test_proxy_auth("pipelined-secret")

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
        # Verify _PrefixedSocket transitions to live socket reads after draining prefix.
        client.sendall(b"after-preface")
        assert backend.recv(1024) == b"after-preface"
        client.close()
        backend.close()
        t.join(timeout=5)
        assert not t.is_alive()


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

    # Adversarially set all proxy env vars + SPARK_CONNECT_AUTHENTICATE_TOKEN.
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
    ws_connect_calls = []

    def local_ws_connect(uri, **kwargs):
        ws_connect_calls.append(uri)
        return real_ws_connect(
            uri.replace("wss://", "ws://", 1),
            proxy=None,
            **kwargs,
        )

    creds = mock.Mock(token="client-adc-token", valid=True)
    proxy.clear_credentials_cache()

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

                # Drop the backend WebSocket and verify the legitimate client
                # transparently reconnects and re-authenticates.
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
        proxy.clear_credentials_cache()
