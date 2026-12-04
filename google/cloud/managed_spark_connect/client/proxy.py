#!/bin/env python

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
import contextlib
import hmac
import logging
import secrets
import socket
import threading
import time

import websockets.sync.client as websocketclient

from google import auth as googleauth
from google.auth.transport import requests as googleauthrequests

logger = logging.getLogger(__name__)

# Local HTTP CONNECT proxy authentication parameters.
_HTTP_CONNECT_TARGET = "managed-spark-connect-proxy.invalid:443"
_HTTP_CONNECT_TIMEOUT_S = 5.0
_HTTP_CONNECT_MAX_HEADER_BYTES = 4096
_PROXY_AUTH_USER = "msc"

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


class bridged_socket(object):
    """Socket-like object that uses a websocket-over-TCP Bridge transport.

    See: https://github.com/google/inverting-proxy/tree/master/utils/tcpbridge
    """

    def __init__(self, websocket_conn):
        self._conn = websocket_conn

    def recv(self, buff_size):
        # N.B. The websockets [recv method](https://websockets.readthedocs.io/en/stable/reference/sync/client.html#websockets.sync.client.ClientConnection.recv)
        # does not support the buff_size parameter, but it does add a `timeout` keyword parameter not supported by normal
        # socket objects.
        #
        # We set that timeout to 60 seconds to prevent any scenarios where we wind up stuck waiting for a message from a websocket connection
        # that never comes.
        msg = self._conn.recv(timeout=60)
        return bytes.fromhex(msg)

    def send(self, msg_bytes):
        msg = bytes.hex(msg_bytes)
        self._conn.send(msg)

    def close(self):
        return self._conn.close()


def connect_tcp_bridge(hostname):
    """Create a socket-like connection to the given hostname using websocket.

    The backend server connected to over the websocket connection must be
    running the TCP-bridge backend corresponding to this frontend.

    Args:
        hostname: The hostname of the server running the TCP-bridge backend.

    Returns:
        A socket-like object with `recv` and `send` methods.
    """
    path = "tcp-over-websocket-bridge/35218cb7-1201-4940-89e8-48d8f03fed96"
    creds, _ = googleauth.default(
        scopes=["https://www.googleapis.com/auth/cloud-platform"]
    )
    creds.refresh(googleauthrequests.Request())

    return websocketclient.connect(
        f"wss://{hostname}/{path}",
        additional_headers={"Authorization": f"Bearer {creds.token}"},
        open_timeout=30,
    )


def forward_bytes(name, from_sock, to_sock):
    """Continuously stream bytes from the `from_sock` to the `to_sock`.

    This method terminates when either the `from_sock` is closed (causing
    it to return a Falsy value from its `recv` method), or the first time
    it hits an exception.

    This method is intended to be run in a separate thread of execution.

    Args:
        name: forwarding thread name
        from_sock: A socket-like object to stream bytes from.
        to_sock: A socket-like object to stream bytes to.
    """
    while True:
        try:
            bs = from_sock.recv(1024)
            if not bs:
                to_sock.close()
                return
            attempt = 0
            while bs and (attempt < 10):
                attempt += 1
                try:
                    to_sock.send(bs)
                    bs = None
                except TimeoutError:
                    # On timeouts during a send, we retry just the send
                    # to make sure we don't lose any bytes.
                    pass
            if bs:
                raise Exception(f"Failed to forward bytes for {name}")
        except TimeoutError:
            # On timeouts during a receive, we retry the entire flow.
            pass
        except Exception as ex:
            logger.debug(f"[{name}] Exception forwarding bytes: {ex}")
            to_sock.close()
            return


def connect_sockets(conn_number, from_sock, to_sock):
    """Create a connection between the two given ports.

    This method continuously streams bytes in both directions between the
    given `from_sock` and `to_sock` socket-like objects.

    The caller is responsible for creating and closing the supplied sockets.
    """
    forward_name = f"{conn_number}-forward"
    t1 = threading.Thread(
        name=forward_name,
        target=forward_bytes,
        args=[forward_name, from_sock, to_sock],
        daemon=True,
    )
    t1.start()
    backward_name = f"{conn_number}-backward"
    t2 = threading.Thread(
        name=backward_name,
        target=forward_bytes,
        args=[backward_name, to_sock, from_sock],
        daemon=True,
    )
    t2.start()
    t1.join()
    t2.join()


class ProxyAuthError(PermissionError):
    """An incoming local proxy connection failed HTTP CONNECT authentication."""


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


def _shutdown_and_close(*socks):
    """Shut down and close each socket, ignoring errors."""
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


class _PrefixedSocket:
    """Socket wrapper that yields buffered pipelined bytes before calling ``recv``."""

    def __init__(self, sock, prefix):
        self._sock = sock
        self._prefix = memoryview(prefix)

    def recv(self, buf_size):
        if self._prefix:
            chunk = bytes(self._prefix[:buf_size])
            self._prefix = self._prefix[len(chunk) :]
            return chunk
        return self._sock.recv(buf_size)

    def send(self, data):
        return self._sock.send(data)

    def sendall(self, data):
        return self._sock.sendall(data)

    def shutdown(self, how):
        return self._sock.shutdown(how)

    def close(self):
        return self._sock.close()

    def gettimeout(self):
        return self._sock.gettimeout()

    def settimeout(self, value):
        return self._sock.settimeout(value)

    def __getattr__(self, name):
        return getattr(self._sock, name)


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

    deadline = time.monotonic() + timeout_s
    buf = bytearray()
    header_end = -1
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ProxyAuthError("HTTP CONNECT handshake timed out")
        conn.settimeout(remaining)
        try:
            chunk = conn.recv(_HTTP_CONNECT_MAX_HEADER_BYTES - len(buf))
        except (TimeoutError, socket.timeout) as exc:
            raise ProxyAuthError("HTTP CONNECT handshake timed out") from exc
        if not chunk:
            raise ProxyAuthError(
                "client closed before completing HTTP CONNECT handshake"
            )
        buf.extend(chunk)
        header_end = buf.find(b"\r\n\r\n")
        if header_end != -1:
            break
        if len(buf) >= _HTTP_CONNECT_MAX_HEADER_BYTES:
            _try_send_http_response(conn, _HTTP_431_RESPONSE)
            raise ProxyAuthError("HTTP CONNECT header exceeds maximum size")

    raw_headers = bytes(buf[:header_end])
    leftover = bytes(buf[header_end + 4 :])
    try:
        header_text = raw_headers.decode("ascii")
    except UnicodeDecodeError as exc:
        _try_send_http_response(conn, _HTTP_400_RESPONSE)
        raise ProxyAuthError("non-ASCII bytes in HTTP CONNECT request") from exc

    lines = header_text.split("\r\n")
    if not lines or any("\r" in line or "\n" in line for line in lines):
        _try_send_http_response(conn, _HTTP_400_RESPONSE)
        raise ProxyAuthError("malformed HTTP CONNECT request")

    parts = lines[0].split(" ")
    if len(parts) != 3:
        _try_send_http_response(conn, _HTTP_400_RESPONSE)
        raise ProxyAuthError("malformed HTTP CONNECT request line")
    method, target, version = parts
    if method != "CONNECT":
        _try_send_http_response(conn, _HTTP_405_RESPONSE)
        raise ProxyAuthError("HTTP method must be CONNECT")
    if target != expected_target or version not in ("HTTP/1.0", "HTTP/1.1"):
        _try_send_http_response(conn, _HTTP_400_RESPONSE)
        raise ProxyAuthError("invalid HTTP CONNECT target or version")

    auth_value = None
    for line in lines[1:]:
        name, sep, value = line.partition(":")
        if not sep or not name or any(ch in name for ch in (" ", "\t")):
            _try_send_http_response(conn, _HTTP_400_RESPONSE)
            raise ProxyAuthError("malformed HTTP header")
        if name.lower() == "proxy-authorization":
            if auth_value is not None:
                _try_send_http_response(conn, _HTTP_407_RESPONSE)
                raise ProxyAuthError("duplicate Proxy-Authorization header")
            auth_value = value.strip(" \t")

    if auth_value is None or not hmac.compare_digest(
        auth_value.encode("ascii"), expected_proxy_auth.encode("ascii")
    ):
        _try_send_http_response(conn, _HTTP_407_RESPONSE)
        raise ProxyAuthError("missing or invalid Proxy-Authorization")

    return leftover


def forward_connection(
    conn_number, conn, addr, target_host, expected_proxy_auth=None
):
    """Authenticate `conn`, open a bridge to `target_host`, and forward bytes.

    Requires a valid HTTP ``CONNECT`` handshake carrying
    ``expected_proxy_auth`` before acquiring Google Application Default
    Credentials or opening the upstream WebSocket bridge. Both the supplied
    incoming connection (`conn`) and the created outgoing connection are
    automatically closed when this method terminates.

    This method should be run inside a daemon thread so that it will not
    block program termination.
    """
    if not isinstance(expected_proxy_auth, str) or not expected_proxy_auth:
        raise ValueError("expected_proxy_auth must be a non-empty string")
    with conn:
        leftover = authenticate_connect_handshake(conn, expected_proxy_auth)
        try:
            ws_cm = connect_tcp_bridge(target_host)
        except Exception:
            _try_send_http_response(conn, _HTTP_502_RESPONSE)
            raise
        with ws_cm as websocket_conn:
            backend_socket = bridged_socket(websocket_conn)
            # Set a timeout on how long we will allow send/recv calls to block
            #
            # The code that reads and writes to this connection will retry
            # on timeouts, so this is a safe change.
            conn.settimeout(10)
            conn.sendall(_HTTP_200_RESPONSE)
            client_socket = (
                _PrefixedSocket(conn, leftover) if leftover else conn
            )
            connect_sockets(conn_number, client_socket, backend_socket)


class ManagedSparkSessionProxy(object):
    """An authenticated local TCP proxy for Dataproc Serverless Sessions.

    Spark Connect clients connect to this proxy on ``127.0.0.1`` using gRPC's
    HTTP ``CONNECT`` handshaker with a per-proxy 256-bit secret in
    ``Proxy-Authorization`` (see :meth:`grpc_channel_options`), then speak
    plaintext ``h2c`` once ``200 Connection Established`` is returned. This
    proxy adds TLS and Google Application Default Credentials authentication
    by tunneling those connections over ``wss://`` to the backend server.
    """

    def __init__(self, port, target_host, auth_token=None):
        self._port = port
        self._target_host = target_host
        self._auth_token = (
            secrets.token_urlsafe(32) if auth_token is None else auth_token
        )
        self._expected_proxy_auth = _make_proxy_auth_header(self._auth_token)
        self._started = False
        self._killed = False
        self._conn_number = 0
        self._frontend_socket = None
        self._conn_lock = threading.Lock()
        self._active_client_sockets = set()

    @property
    def port(self):
        """The local port the proxy is listening on"""
        return self._port

    @property
    def proxy_authorization(self):
        """The ``Proxy-Authorization`` header value required by this proxy."""
        return self._expected_proxy_auth

    def grpc_channel_options(self):
        """Return gRPC channel options that authenticate against this proxy."""
        return [
            ("grpc.enable_http_proxy", 0),
            ("grpc.address_http_proxy_enabled_addresses", ""),
            ("grpc.http_connect_server", _HTTP_CONNECT_TARGET),
            (
                "grpc.http_connect_headers",
                f"Proxy-Authorization:{self._expected_proxy_auth}",
            ),
        ]

    def authenticate_connection(self, conn):
        """Run this proxy's HTTP ``CONNECT`` authentication handshake on ``conn``."""
        return authenticate_connect_handshake(conn, self._expected_proxy_auth)

    def start(self, daemon=True):
        """Start the proxy.

        By the time this method returns the proxy has already started listening
        on its local port will accept incoming connections.
        """
        if self._started:
            raise Exception("Managed Spark session proxy already started")
        self._started = True
        s = threading.Semaphore(value=0)
        t = threading.Thread(target=self._run, args=[s], daemon=daemon)
        t.start()
        s.acquire()

    def _handle_connection(self, conn_number, conn, addr):
        try:
            forward_connection(
                conn_number,
                conn,
                addr,
                self._target_host,
                expected_proxy_auth=self._expected_proxy_auth,
            )
        except ProxyAuthError as exc:
            if not self._killed:
                logger.warning(
                    "Rejected unauthenticated proxy connection %s from %s: %s",
                    conn_number,
                    addr,
                    exc,
                )
        except Exception:
            if not self._killed:
                logger.debug(
                    "Proxy connection %s failed", conn_number, exc_info=True
                )
        finally:
            _shutdown_and_close(conn)
            with self._conn_lock:
                self._active_client_sockets.discard(conn)

    def _run(self, s):
        with socket.create_server(("127.0.0.1", self._port)) as frontend_socket:
            self._frontend_socket = frontend_socket
            if self._port == 0:
                self._port = frontend_socket.getsockname()[1]
            s.release()
            while not self._killed:
                try:
                    conn, addr = frontend_socket.accept()
                except OSError:
                    if self._killed:
                        break
                    raise
                logger.debug(f"Accepted a connection from {addr}...")
                self._conn_number += 1
                with self._conn_lock:
                    if self._killed:
                        _shutdown_and_close(conn)
                        break
                    self._active_client_sockets.add(conn)
                threading.Thread(
                    target=self._handle_connection,
                    args=[self._conn_number, conn, addr],
                    daemon=True,
                ).start()

    def stop(self):
        """Stop the proxy and close its sockets."""
        with self._conn_lock:
            self._killed = True
            client_sockets = list(self._active_client_sockets)
            self._active_client_sockets.clear()
        if self._frontend_socket is not None:
            _shutdown_and_close(self._frontend_socket)
        _shutdown_and_close(*client_sockets)


@contextlib.contextmanager
def managed_spark_session_proxy(port, target_host, auth_token=None):
    """Context manager for creating a Managed Spark session proxy.

    Usage:
        with managed_spark_session_proxy(0, backend_hostname) as p:
           local_port = p.port
           options = p.grpc_channel_options()
           ...

    Args:
        port: The local port to listen on. Use `0` to pick a free port.
        target_host: The backend to proxy connections to.
        auth_token: Optional secret token for ``Proxy-Authorization``. If
            omitted, a fresh 256-bit random token is generated.

    Returns:
        A context manager wrapping a ManagedSparkSessionProxy instance.
    """
    proxy = ManagedSparkSessionProxy(port, target_host, auth_token=auth_token)
    try:
        proxy.start(daemon=False)
        yield proxy
    finally:
        proxy.stop()
