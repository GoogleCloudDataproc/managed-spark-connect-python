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

from google.cloud.dataproc_spark_connect.client.proxy import connect_sockets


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
    from google.cloud.dataproc_spark_connect.client import proxy

    return proxy._make_proxy_auth_header(token)


def _send_connect(sock, auth_header, target=None, version="HTTP/1.1"):
    from google.cloud.dataproc_spark_connect.client import proxy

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
    from google.cloud.dataproc_spark_connect.client import proxy

    p1 = proxy.DataprocSessionProxy(0, "h")
    p2 = proxy.DataprocSessionProxy(0, "h")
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

    for bad in (
        "",
        "has:colon",
        "has space",
        "has\r\nnewline",
        "non-ascii-\u00e9",
    ):
        with pytest.raises(ValueError):
            proxy.DataprocSessionProxy(0, "h", auth_token=bad)


def test_forward_connection_fails_closed_without_expected_proxy_auth():
    from google.cloud.dataproc_spark_connect.client import proxy

    with mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge:
        for bad_auth in (None, ""):
            with pytest.raises(ValueError):
                proxy.forward_connection(
                    1,
                    mock.MagicMock(),
                    ("127.0.0.1", 1),
                    "h",
                    expected_proxy_auth=bad_auth,
                )
    connect_bridge.assert_not_called()


def test_proxy_stop_closes_listener():
    from google.cloud.dataproc_spark_connect.client import proxy

    p = proxy.DataprocSessionProxy(0, "h")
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
        (b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", b"405 Method Not Allowed"),
        (
            b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
            b"405 Method Not Allowed",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Host: dataproc-spark-connect-proxy.invalid:443\r\n\r\n",
            b"407 Proxy Authentication Required",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic d3Jvbmc6dG9rZW4=\r\n\r\n",
            b"407 Proxy Authentication Required",
        ),
        (
            b"CONNECT evil.example:443 HTTP/1.1\r\n"
            b"Proxy-Authorization: Basic ZHNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/2.0\r\n"
            b"Proxy-Authorization: Basic ZHNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"BadHeaderLine\r\n\r\n",
            b"400 Bad Request",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"Proxy-Authorization : Basic ZHNjOnRlc3Q=\r\n\r\n",
            b"400 Bad Request",
        ),
        (
            b"CONNECT dataproc-spark-connect-proxy.invalid:443 HTTP/1.1\r\n"
            b"X-Bad: \xff\xfe\r\n\r\n",
            b"400 Bad Request",
        ),
    ],
)
def test_proxy_rejects_unauthenticated_and_malformed_requests_before_ws(
    raw_request, expected_status
):
    from google.cloud.dataproc_spark_connect.client import proxy

    with mock.patch.object(proxy, "connect_tcp_bridge") as connect_bridge:
        p = proxy.DataprocSessionProxy(0, "h", auth_token="test")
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


def test_authenticate_rejects_duplicate_oversized_timeout_and_eof():
    from google.cloud.dataproc_spark_connect.client import proxy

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
            with pytest.raises(proxy.ProxyAuthError, match="duplicate"):
                proxy.authenticate_connect_handshake(server, expected)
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
        with pytest.raises(proxy.ProxyAuthError, match="maximum size"):
            proxy.authenticate_connect_handshake(server, expected)
        client.settimeout(2)
        assert b"431 Request Header Fields Too Large" in _recv_http_response(
            client
        )

    # Slow-loris timeout -> ProxyAuthError
    client2, server2 = socket.socketpair()
    with client2, server2:
        client2.sendall(b"CONNECT ")
        with pytest.raises(proxy.ProxyAuthError, match="timed out"):
            proxy.authenticate_connect_handshake(
                server2, expected, timeout_s=0.05
            )

    # Immediate EOF -> ProxyAuthError
    client3, server3 = socket.socketpair()
    with server3:
        client3.close()
        with pytest.raises(proxy.ProxyAuthError, match="closed"):
            proxy.authenticate_connect_handshake(server3, expected)


def test_forward_connection_preserves_pipelined_bytes_and_returns_502_on_ws_error():
    from google.cloud.dataproc_spark_connect.client import proxy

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

    # 2. Pipelined bytes after CONNECT are forwarded intact.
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
        client.close()
        backend.close()
        t.join(timeout=5)
        assert not t.is_alive()


def test_proxied_channel_passes_connect_auth_options():
    from google.cloud.dataproc_spark_connect.client import core

    expected_opts = [
        ("grpc.enable_http_proxy", 0),
        ("grpc.address_http_proxy_enabled_addresses", ""),
        (
            "grpc.http_connect_server",
            "dataproc-spark-connect-proxy.invalid:443",
        ),
        ("grpc.http_connect_headers", "Proxy-Authorization:Basic ZHNjOnNlYw=="),
    ]
    fake_ch = mock.Mock()
    # PySpark 3.5's ChannelBuilder has no .set() method; verify ProxiedChannel
    # works both with and without .set().
    fake_builder = mock.Mock(spec=["toChannel"])
    fake_builder.toChannel.return_value = fake_ch
    with (
        mock.patch.object(core.proxy, "DataprocSessionProxy") as proxy_cls,
        mock.patch.object(
            core, "ChannelBuilder", return_value=fake_builder
        ) as builder_cls,
    ):
        proxy_cls.return_value.port = 23456
        proxy_cls.return_value.grpc_channel_options.return_value = expected_opts

        ch = core.ProxiedChannel("example.com", None)

    assert ch._proxied_connect_url == "sc://127.0.0.1:23456"
    builder_cls.assert_called_once_with(
        "sc://127.0.0.1:23456", channelOptions=expected_opts
    )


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

    from google.cloud.dataproc_spark_connect.client import core, proxy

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
