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
import errno
import hmac
import logging
import re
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


class ProxyAuthError(Exception):
    """An incoming local proxy connection failed HTTP CONNECT authentication."""

    def __init__(self, message, *, response=None, code=None):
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
    *,
    expected_proxy_auth,
    on_handshake_done=None,
    on_backend_open=None,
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
    with conn:
        if not isinstance(expected_proxy_auth, str) or not expected_proxy_auth:
            raise ValueError("expected_proxy_auth must be a non-empty string")
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        try:
            leftover = authenticate_connect_handshake(conn, expected_proxy_auth)
        finally:
            if on_handshake_done is not None:
                on_handshake_done()
        try:
            ws_cm = connect_tcp_bridge(target_host)
        except Exception:
            _try_send_http_response(conn, _HTTP_502_RESPONSE)
            raise
        with ws_cm as websocket_conn:
            backend_socket = bridged_socket(websocket_conn)
            if on_backend_open is not None:
                on_backend_open(backend_socket)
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
    """An authenticated local TCP proxy for Managed Spark Serverless Sessions.

    Spark Connect clients connect to this proxy on ``127.0.0.1`` using gRPC's
    HTTP ``CONNECT`` handshaker with a per-proxy 256-bit secret in
    ``Proxy-Authorization`` (see :meth:`grpc_channel_options`), then speak
    plaintext ``h2c`` once ``200 Connection Established`` is returned. This
    proxy adds TLS and Google Application Default Credentials authentication
    by tunneling those connections over ``wss://`` to the backend server.
    """

    def __init__(self, port, target_host):
        self._port = port
        self._target_host = target_host
        self._auth_token = secrets.token_urlsafe(32)
        self._expected_proxy_auth = _make_proxy_auth_header(self._auth_token)
        self._started = False
        self._killed = False
        self._conn_number = 0
        self._frontend_socket = None
        self._accept_thread = None
        self._start_error = None
        self._conn_lock = threading.Lock()
        self._active_client_sockets = set()
        self._conn_threads = set()
        # Bounds concurrent pending HTTP CONNECT handshakes so an unauthenticated
        # local flood cannot exhaust file descriptors or OS threads.
        self._handshake_slots = threading.BoundedSemaphore(
            _MAX_CONCURRENT_HANDSHAKES
        )
        self._auth_reject_logged = False
        self._conn_failure_logged = False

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

    def start(self, daemon=True):
        """Start the proxy.

        By the time this method returns the proxy has already started listening
        on its local port will accept incoming connections.
        """
        if self._started:
            raise Exception("Managed Spark session proxy already started")
        self._started = True
        self._start_error = None
        s = threading.Semaphore(value=0)
        t = threading.Thread(target=self._run, args=[s], daemon=daemon)
        self._accept_thread = t
        t.start()
        s.acquire()
        if self._start_error is not None:
            t.join(timeout=1.0)
            raise self._start_error

    def _on_backend_open(self, backend_socket):
        with self._conn_lock:
            if not self._killed:
                self._conn_failure_logged = False
                return
        # stop() ran while this thread was still connecting.
        _shutdown_and_close(backend_socket)
        raise ConnectionAbortedError("proxy stopped")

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
        self, conn_number, conn, addr, *, handshake_slot_acquired=False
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
                expected_proxy_auth=self._expected_proxy_auth,
                on_handshake_done=release_handshake_slot,
                on_backend_open=self._on_backend_open,
            )
        except ProxyAuthError as exc:
            if not self._killed:
                self._log_auth_rejection(conn_number, addr, exc)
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
                    if not self._killed:
                        self._log_auth_rejection(
                            None, addr, "too many concurrent handshakes"
                        )
                    _shutdown_and_close(conn)
                    continue
                logger.debug(f"Accepted a connection from {addr}...")
                self._conn_number += 1
                t = threading.Thread(
                    target=self._handle_connection,
                    args=[self._conn_number, conn, addr],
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
        """Stop the proxy, close its sockets, and wait briefly for threads."""
        with self._conn_lock:
            self._killed = True
            client_sockets = list(self._active_client_sockets)
            threads = [self._accept_thread, *self._conn_threads]
            self._active_client_sockets.clear()
        if self._frontend_socket is not None:
            _shutdown_and_close(self._frontend_socket)
        _shutdown_and_close(*client_sockets)
        current = threading.current_thread()
        deadline = time.monotonic() + 2.0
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
