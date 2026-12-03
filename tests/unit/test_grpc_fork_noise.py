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
"""Regression tests for gRPC fork-noise suppression, auth pre-warming, and proxy teardown."""

from concurrent import futures
import datetime
import gc
import json
import os
import shutil
import socket
import subprocess
import sys
import textwrap
import threading
from unittest import mock
import warnings

import grpc
from pyspark.sql.connect import proto
from pyspark.sql.connect.proto import base_pb2_grpc
import pytest
import websockets.exceptions
import websockets.sync.client as websocketclient
import websockets.sync.server as websocketserver

from google.cloud.managed_spark_connect.client import core
from google.cloud.managed_spark_connect.client import proxy


class _PrewarmTrackingCredentials:
    """Real-shaped credentials that fork ``true`` on refresh and record thread info."""

    def __init__(self):
        self.valid = False
        self.token = None
        self.expiry = None
        self.refresh_threads = []

    def refresh(self, _request):
        self.refresh_threads.append(threading.current_thread().name)
        subprocess.run([sys.executable, "-c", "pass"], check=True)
        self.token = "prewarmed-token"
        self.valid = True
        self.expiry = datetime.datetime.now(datetime.timezone.utc).replace(
            tzinfo=None
        ) + datetime.timedelta(hours=1)


def _start_ws_to_grpc_bridge(grpc_port: int):
    """Start a local WebSocket server that bridges hex frames to 127.0.0.1:grpc_port."""

    def handle_ws(ws_conn):
        with socket.create_connection(("127.0.0.1", grpc_port)) as tcp_sock:
            tcp_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            tcp_sock.settimeout(0.2)
            closed = threading.Event()

            def ws_to_tcp():
                try:
                    while not closed.is_set():
                        msg = ws_conn.recv(timeout=10)
                        if not msg:
                            break
                        tcp_sock.sendall(bytes.fromhex(msg))
                except Exception:
                    pass
                finally:
                    closed.set()
                    proxy._shutdown_and_close(tcp_sock)
                    try:
                        ws_conn.close_socket()
                    except Exception:
                        pass

            def tcp_to_ws():
                try:
                    while not closed.is_set():
                        try:
                            data = tcp_sock.recv(65536)
                        except TimeoutError:
                            continue
                        if not data:
                            break
                        ws_conn.send(data.hex())
                except Exception:
                    pass
                finally:
                    closed.set()
                    try:
                        ws_conn.close_socket()
                    except Exception:
                        pass
                    try:
                        ws_conn.close()
                    except Exception:
                        pass

            t1 = threading.Thread(target=ws_to_tcp, daemon=True)
            t2 = threading.Thread(target=tcp_to_ws, daemon=True)
            t1.start()
            t2.start()
            t1.join()
            t2.join()

    ws_server = websocketserver.serve(handle_ws, "127.0.0.1", 0)
    ws_port = ws_server.socket.getsockname()[1]
    server_thread = threading.Thread(
        target=ws_server.serve_forever, daemon=True
    )
    server_thread.start()
    return ws_server, ws_port, server_thread


def test_import_sets_default_grpc_verbosity_before_grpc_loads():
    """Importing managed_spark_connect sets GRPC_VERBOSITY=ERROR before grpc loads."""
    env = dict(os.environ)
    env.pop("GRPC_VERBOSITY", None)
    env.pop("GRPC_ENABLE_FORK_SUPPORT", None)

    code = textwrap.dedent("""
        import builtins
        import json
        import os
        import sys

        assert "grpc" not in sys.modules
        grpc_import_env = {}
        orig_import = builtins.__import__

        def tracking_import(name, globals=None, locals=None, fromlist=(), level=0):
            if (name == "grpc" or name.startswith("grpc.")) and "verbosity_at_grpc_import" not in grpc_import_env:
                grpc_import_env["verbosity_at_grpc_import"] = os.environ.get("GRPC_VERBOSITY")
                grpc_import_env["fork_support_at_grpc_import"] = os.environ.get("GRPC_ENABLE_FORK_SUPPORT")
            return orig_import(name, globals, locals, fromlist, level)

        builtins.__import__ = tracking_import
        import google.cloud.managed_spark_connect  # noqa: F401

        print(json.dumps({
            "verbosity_after": os.environ.get("GRPC_VERBOSITY"),
            "fork_support_after": os.environ.get("GRPC_ENABLE_FORK_SUPPORT"),
            **grpc_import_env,
        }))
    """)
    proc = subprocess.run(
        # Code on stdin, not -c: see _run_python in test_init.py.
        [sys.executable, "-"],
        input=code,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["verbosity_at_grpc_import"] == "ERROR"
    assert data["verbosity_after"] == "ERROR"
    assert data["fork_support_at_grpc_import"] is None
    assert data["fork_support_after"] is None


def test_import_respects_user_provided_grpc_verbosity():
    """User-supplied GRPC_VERBOSITY is preserved via os.environ.setdefault."""
    env = dict(os.environ)
    env["GRPC_VERBOSITY"] = "DEBUG"
    env["GRPC_ENABLE_FORK_SUPPORT"] = "1"

    code = textwrap.dedent("""
        import json
        import os
        import google.cloud.managed_spark_connect  # noqa: F401

        print(json.dumps({
            "verbosity": os.environ.get("GRPC_VERBOSITY"),
            "fork_support": os.environ.get("GRPC_ENABLE_FORK_SUPPORT"),
        }))
    """)
    proc = subprocess.run(
        # Code on stdin, not -c: see _run_python in test_init.py.
        [sys.executable, "-"],
        input=code,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["verbosity"] == "DEBUG"
    assert data["fork_support"] == "1"


def _clean_loopback_env(extra=None):
    """Subprocess env without proxy vars or GRPC_VERBOSITY."""
    env = {
        k: v
        for k, v in os.environ.items()
        if k.lower()
        not in (
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "grpc_verbosity",
            "grpc_enable_fork_support",
        )
    }
    if extra:
        env.update(extra)
    return env


def test_import_after_dataproc_sets_grpc_verbosity_and_resets_config_vars():
    """Importing dataproc_v1 first still lets managed_spark_connect default GRPC_VERBOSITY."""
    code = textwrap.dedent("""
        import json
        import os
        import sys
        from google.cloud.dataproc_v1 import Session  # noqa: F401

        assert "grpc" in sys.modules
        cygrpc = sys.modules["grpc._cython.cygrpc"]
        real_reset = cygrpc.reset_grpc_config_vars
        reset_calls = []

        def tracked_reset():
            reset_calls.append(os.environ.get("GRPC_VERBOSITY"))
            return real_reset()

        cygrpc.reset_grpc_config_vars = tracked_reset
        import google.cloud.managed_spark_connect  # noqa: F401

        print(json.dumps({
            "verbosity": os.environ.get("GRPC_VERBOSITY"),
            "reset_calls": reset_calls,
        }))
    """)
    proc = subprocess.run(
        [sys.executable, "-"],
        input=code,
        env=_clean_loopback_env(),
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["verbosity"] == "ERROR"
    assert data["reset_calls"] == ["ERROR"]


def test_import_after_dataproc_respects_user_provided_grpc_verbosity():
    """Explicit GRPC_VERBOSITY still wins when dataproc_v1 was imported first."""
    code = textwrap.dedent("""
        import json
        import os
        import sys
        from google.cloud.dataproc_v1 import Session  # noqa: F401

        cygrpc = sys.modules["grpc._cython.cygrpc"]
        reset_calls = []
        orig_reset = cygrpc.reset_grpc_config_vars

        def tracked_reset():
            reset_calls.append(True)
            return orig_reset()

        cygrpc.reset_grpc_config_vars = tracked_reset
        import google.cloud.managed_spark_connect  # noqa: F401

        print(json.dumps({
            "verbosity": os.environ.get("GRPC_VERBOSITY"),
            "reset_calls": reset_calls,
        }))
    """)
    proc = subprocess.run(
        [sys.executable, "-"],
        input=code,
        env=_clean_loopback_env({"GRPC_VERBOSITY": "DEBUG"}),
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["verbosity"] == "DEBUG"
    assert data["reset_calls"] == []


@pytest.mark.parametrize(
    "mode",
    [
        "sync_channel",
        "aio_channel",
        "call_credentials",
        pytest.param(
            "ssl_server_credentials",
            marks=pytest.mark.skipif(
                not sys.platform.startswith("linux"),
                reason="Linux /proc thread detection only",
            ),
        ),
        pytest.param(
            "local_server_credentials",
            marks=pytest.mark.skipif(
                not sys.platform.startswith("linux"),
                reason="Linux /proc thread detection only",
            ),
        ),
    ],
)
def test_import_after_grpc_runtime_started_does_not_reset_config_vars(mode):
    """Once gRPC channels/creds/threads exist, import must not reset ConfigVars."""
    if mode == "sync_channel":
        setup = textwrap.dedent("""
            import grpc
            ch = grpc.insecure_channel("127.0.0.1:1")
            def run_import():
                import google.cloud.managed_spark_connect  # noqa: F401
            try:
                run_import()
            finally:
                ch.close()
        """)
    elif mode == "aio_channel":
        setup = textwrap.dedent("""
            import asyncio
            import grpc.aio
            async def run_import():
                ch = grpc.aio.insecure_channel("127.0.0.1:1")
                try:
                    import google.cloud.managed_spark_connect  # noqa: F401
                finally:
                    await ch.close()
            asyncio.run(run_import())
        """)
    elif mode == "call_credentials":
        setup = textwrap.dedent("""
            import grpc
            _creds = grpc.access_token_call_credentials("tok")
            import google.cloud.managed_spark_connect  # noqa: F401
        """)
    elif mode == "ssl_server_credentials":
        setup = textwrap.dedent("""
            import grpc
            _creds = grpc.ssl_server_credentials([(b"k", b"c")])
            import google.cloud.managed_spark_connect  # noqa: F401
        """)
    else:
        setup = textwrap.dedent("""
            import grpc
            _creds = grpc.local_server_credentials()
            import google.cloud.managed_spark_connect  # noqa: F401
        """)

    code = textwrap.dedent(f"""
        import json
        import os
        import sys
        import grpc  # noqa: F401

        cygrpc = sys.modules["grpc._cython.cygrpc"]
        reset_calls = []
        orig_reset = cygrpc.reset_grpc_config_vars

        def tracked_reset():
            reset_calls.append(True)
            return orig_reset()

        cygrpc.reset_grpc_config_vars = tracked_reset
        {textwrap.indent(setup, "        ").lstrip()}

        print(json.dumps({{
            "verbosity": os.environ.get("GRPC_VERBOSITY"),
            "reset_calls": reset_calls,
        }}))
    """)
    proc = subprocess.run(
        [sys.executable, "-"],
        input=code,
        env=_clean_loopback_env(),
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["verbosity"] is None
    assert data["reset_calls"] == []


@pytest.mark.parametrize(
    ("comm", "expected"),
    [
        ("python", False),
        ("grpc_global_tim", True),
        ("event_engine", True),
        ("lifeguard", True),
    ],
)
def test_has_grpc_core_threads_parses_proc_comm(monkeypatch, comm, expected):
    """Linux /proc thread check recognizes gRPC C-core background thread names."""
    import io
    import google.cloud.managed_spark_connect as pkg

    monkeypatch.setattr(pkg.sys, "platform", "linux")
    monkeypatch.setattr(pkg.os, "listdir", lambda _path: ["100", "101"])

    def fake_open(path, *args, **kwargs):
        if path == "/proc/self/task/100/comm":
            return io.StringIO("python\n")
        if path == "/proc/self/task/101/comm":
            return io.StringIO(f"{comm}\n")
        raise FileNotFoundError(path)

    monkeypatch.setattr("builtins.open", fake_open)
    assert pkg._has_grpc_core_threads() is expected


def _start_slow_grpc_server_subprocess(env):
    """Start a separate-process gRPC server with a slow unary RPC."""
    server_code = textwrap.dedent("""
        import sys
        import time
        from concurrent import futures
        import grpc

        class Handler(grpc.GenericRpcHandler):
            def service(self, _details):
                return grpc.unary_unary_rpc_method_handler(
                    lambda _req, _ctx: (time.sleep(0.4) or b"ok")
                )

        server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
        server.add_generic_rpc_handlers((Handler(),))
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        print(port, flush=True)
        sys.stdin.read()
        server.stop(0)
    """)
    srv = subprocess.Popen(
        [sys.executable, "-c", server_code],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    port_line = srv.stdout.readline().strip()
    assert port_line.isdigit(), f"Server failed to start: {srv.stderr.read()}"
    return srv, int(port_line)


@pytest.mark.skipif(os.name != "posix", reason="POSIX fork() handlers only")
def test_import_after_dataproc_silences_grpc_fork_info_logs():
    """Importing dataproc_v1 then managed_spark_connect suppresses gRPC INFO fork logs."""
    env = _clean_loopback_env(
        {
            "GRPC_ENABLE_FORK_SUPPORT": "1",
            "GRPC_POLL_STRATEGY": "poll",
        }
    )
    srv, port = _start_slow_grpc_server_subprocess(env)
    try:
        code = textwrap.dedent(f"""
            import os
            import subprocess
            import sys
            import threading
            import time

            from google.cloud.dataproc_v1 import Session  # noqa: F401
            import google.cloud.managed_spark_connect  # noqa: F401
            import grpc

            assert os.environ.get("GRPC_VERBOSITY") == "ERROR"
            if hasattr(subprocess, "_USE_VFORK"):
                subprocess._USE_VFORK = False

            ch = grpc.insecure_channel("127.0.0.1:{port}")
            t = threading.Thread(
                target=lambda: ch.unary_unary("/x/y")(b"", timeout=5)
            )
            t.start()
            time.sleep(0.1)
            subprocess.run([sys.executable, "-c", "pass"], close_fds=True, check=True)
            t.join()
            ch.close()
        """)
        proc = subprocess.run(
            [sys.executable, "-"],
            input=code,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert "fork_posix.cc" not in proc.stderr
        assert "FD from fork parent still in poll list" not in proc.stderr
    finally:
        srv.stdin.close()
        srv.wait(timeout=10)


@pytest.mark.skipif(
    os.name != "posix" or not shutil.which("ps"),
    reason="POSIX ps only",
)
def test_ps_proc_lookup_avoids_grpc_fork_noise_during_active_rpc():
    """ide._ps_proc_lookup uses posix_spawn so it avoids gRPC fork() handlers."""
    env = _clean_loopback_env(
        {
            "GRPC_ENABLE_FORK_SUPPORT": "1",
            "GRPC_POLL_STRATEGY": "poll",
        }
    )
    srv, port = _start_slow_grpc_server_subprocess(env)
    try:
        code = textwrap.dedent(f"""
            import os
            import subprocess
            import threading
            import time
            import grpc

            # Start gRPC before importing managed_spark_connect so GRPC_VERBOSITY
            # remains unset and any fork() during an RPC would log at INFO.
            ch = grpc.insecure_channel("127.0.0.1:{port}")
            from google.cloud.managed_spark_connect import ide

            assert "GRPC_VERBOSITY" not in os.environ
            if hasattr(subprocess, "_USE_VFORK"):
                subprocess._USE_VFORK = False

            t = threading.Thread(
                target=lambda: ch.unary_unary("/x/y")(b"", timeout=5)
            )
            t.start()
            time.sleep(0.1)
            info = ide._ps_proc_lookup()(os.getpid())
            assert info is not None and info.pid == os.getpid()
            t.join()
            ch.close()
        """)
        proc = subprocess.run(
            [sys.executable, "-"],
            input=code,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert "fork_posix.cc" not in proc.stderr
        assert "FD from fork parent still in poll list" not in proc.stderr
    finally:
        srv.stdin.close()
        srv.wait(timeout=10)


def test_dataproc_clients_prewarm_and_share_credentials(monkeypatch):
    """SessionControllerClient and SessionTemplateControllerClient pre-warm and reuse ADC."""
    from google.api_core.client_options import ClientOptions
    from google.auth.exceptions import DefaultCredentialsError

    from google.cloud.managed_spark_connect import session as session_mod
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    session_mod.clear_dataproc_caches()
    creds = _PrewarmTrackingCredentials()
    default_calls = []

    def fake_default(scopes=None):
        default_calls.append(threading.current_thread().name)
        return creds, "test-project"

    seen_session_creds = []
    seen_template_creds = []

    class FakeSessionClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            # Credentials must already be refreshed before the client opens a channel.
            assert credentials is creds
            assert credentials.valid is True
            assert credentials.token == "prewarmed-token"
            seen_session_creds.append(credentials)

    class FakeTemplateClient:

        def __init__(self, client_options=None, credentials=None, **kwargs):
            seen_template_creds.append(credentials)

    monkeypatch.setattr(proxy.googleauth, "default", fake_default)
    monkeypatch.setattr(
        session_mod.dataproc_v1, "SessionControllerClient", FakeSessionClient
    )
    monkeypatch.setattr(
        session_mod.dataproc_v1,
        "SessionTemplateControllerClient",
        FakeTemplateClient,
    )
    try:
        inst = Instrumentation([InMemorySink()])
        builder = (
            session_mod.ManagedSparkSession.builder.projectId("test-project")
            .location("us-central1")
            .instrumentation(inst)
        )
        session_client = builder.session_controller_client
        template_client = builder.session_template_controller_client
        assert builder.session_controller_client is session_client
        assert builder.session_template_controller_client is template_client

        assert len(default_calls) == 1
        assert creds.refresh_threads == [threading.current_thread().name]
        assert seen_session_creds == [creds]
        assert seen_template_creds == [creds]
        assert [
            r["attrs"]["had_token"]
            for r in inst.records
            if r.get("name") == "auth.token_refreshed"
        ] == [False]

        # When a cached client's credentials later expire, the next cache hit
        # refreshes them synchronously on the calling thread while keeping the
        # cached client instance.
        creds.valid = False
        assert builder.session_controller_client is session_client
        assert creds.valid is True
        assert creds.refresh_threads == [
            threading.current_thread().name,
            threading.current_thread().name,
        ]

        # Clearing caches replaces both clients even on the same Builder.
        session_mod.clear_dataproc_caches()
        assert builder.session_template_controller_client is not template_client
        assert seen_template_creds == [creds, creds]

        # Custom credentials/certs on client_options omit shared ADC credentials.
        for custom_opts in (
            ClientOptions(
                api_endpoint="us-central1-dataproc.googleapis.com",
                api_key="test-api-key",
            ),
            ClientOptions(
                api_endpoint="us-central1-dataproc.googleapis.com",
                client_cert_source=lambda: (b"cert", b"key"),
            ),
        ):
            custom_builder = session_mod.ManagedSparkSession.builder.location(
                "us-central1"
            )
            custom_builder._client_options = custom_opts
            _ = custom_builder.session_template_controller_client
            assert seen_template_creds[-1] is None

        # Pre-warm refresh failure still passes creds to the client, and clears
        # the credentials cache so the next lookup recovers cleanly.
        session_mod.clear_dataproc_caches()
        broken_creds = mock.Mock(valid=False, token=None)
        broken_creds.refresh.side_effect = RuntimeError(
            "transient refresh boom"
        )
        recovered_creds = _PrewarmTrackingCredentials()
        default_seq = iter(
            [
                (broken_creds, "test-project"),
                (recovered_creds, "test-project"),
            ]
        )
        monkeypatch.setattr(
            proxy.googleauth,
            "default",
            lambda scopes=None: next(default_seq),
        )
        fallback_creds = []

        class RecordingSessionClient:

            def __init__(self, client_options=None, credentials=None, **kwargs):
                fallback_creds.append(credentials)

        monkeypatch.setattr(
            session_mod.dataproc_v1,
            "SessionControllerClient",
            RecordingSessionClient,
        )
        opts = ClientOptions(api_endpoint="us-central1-dataproc.googleapis.com")
        broken_client = session_mod._create_session_controller_client(opts)
        assert fallback_creds == [broken_creds]

        recovered_client = session_mod._create_session_controller_client(opts)
        assert recovered_client is not broken_client
        assert fallback_creds == [broken_creds, recovered_creds]
        assert recovered_creds.valid is True

        session_mod.clear_dataproc_caches()
        monkeypatch.setattr(
            proxy.googleauth,
            "default",
            mock.Mock(side_effect=DefaultCredentialsError("no adc")),
        )
        with pytest.raises(DefaultCredentialsError):
            session_mod._create_session_controller_client(
                ClientOptions(
                    api_endpoint="us-central1-dataproc.googleapis.com"
                )
            )
    finally:
        session_mod.clear_dataproc_caches()


def test_proxied_channel_prewarms_credentials_on_init(monkeypatch):
    """ProxiedChannel.__init__ warms and refreshes credentials before any RPC."""
    from google.cloud.managed_spark_connect.instrumentation import (
        InMemorySink,
        Instrumentation,
    )

    proxy.clear_credentials_cache()
    creds = _PrewarmTrackingCredentials()
    default_calls = []

    def fake_default(scopes=None):
        default_calls.append((threading.current_thread().name, scopes))
        return creds, "test-project"

    monkeypatch.setattr(proxy.googleauth, "default", fake_default)

    inst = Instrumentation([InMemorySink()])
    ch = core.ProxiedChannel("localhost", lambda: True, instrumentation=inst)
    try:
        # Credentials were discovered and refreshed synchronously on the calling
        # thread during ProxiedChannel.__init__, before any RPC connected.
        assert len(default_calls) == 1
        assert default_calls[0][0] == threading.current_thread().name
        assert creds.refresh_threads == [threading.current_thread().name]
        assert creds.valid is True
        assert creds.token == "prewarmed-token"
        # The initial refresh is traced with the channel's recorder.
        assert [
            r["attrs"]["had_token"]
            for r in inst.records
            if r.get("name") == "auth.token_refreshed"
        ] == [False]

        # Subsequent get_refreshed_credentials() in the proxy thread hits the
        # warmed cache without re-running google.auth.default or creds.refresh.
        reused = proxy.get_refreshed_credentials()
        assert reused is creds
        assert len(default_calls) == 1
        assert len(creds.refresh_threads) == 1
    finally:
        ch.close()
        proxy.clear_credentials_cache()


def test_proxied_channel_opens_when_credential_prewarm_fails():
    """No credentials yet only skips the pre-warm."""
    from google.auth.exceptions import DefaultCredentialsError

    def no_credentials(*args, **kwargs):
        raise DefaultCredentialsError("no credentials")

    with mock.patch("google.auth.default", side_effect=no_credentials):
        ch = core.ProxiedChannel("localhost", lambda: True)
    try:
        assert ch._proxy.port > 0
    finally:
        ch.close()


def test_session_get_or_create_prewarms_and_stop_cleans_up_proxy(monkeypatch):
    """Builder.getOrCreate() pre-warms credentials and session.stop() stops the proxy cleanly."""
    from google.cloud.dataproc_v1 import Session
    from pyspark.sql.connect.client.core import ConfigResult
    from pyspark.sql.connect.proto import ConfigResponse

    from google.cloud.managed_spark_connect import ManagedSparkSession
    from google.cloud.managed_spark_connect import session as session_mod

    for proxy_var in (
        "http_proxy",
        "https_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
    ):
        monkeypatch.delenv(proxy_var, raising=False)

    session_mod.clear_dataproc_caches()
    creds = _PrewarmTrackingCredentials()

    session_id = "sc-20261019-120000-prewrm"
    session_uuid = "c002e4ef-fe5e-41a8-a157-160aa73e4f7f"
    response = Session()
    response.name = (
        f"projects/test-project/locations/test-region/sessions/{session_id}"
    )
    response.uuid = session_uuid
    response.state = Session.State.ACTIVE
    response.runtime_config.version = "3.0"
    response.runtime_info.endpoints = {
        "Spark Connect Server": "sc://spark-connect-server.example.com:443"
    }

    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always", ResourceWarning)
        with (
            mock.patch(
                "google.auth.default", return_value=(creds, "test-project")
            ),
            mock.patch(
                "google.cloud.dataproc_v1.SessionControllerClient"
            ) as client_cls,
            mock.patch(
                "pyspark.sql.connect.client.SparkConnectClient.config",
                return_value=ConfigResult.fromProto(ConfigResponse()),
            ),
            mock.patch.object(
                ManagedSparkSession.Builder,
                "generate_session_id",
                return_value=session_id,
            ),
            mock.patch(
                "google.cloud.managed_spark_connect.session.is_s8s_session_active",
                return_value=True,
            ),
            mock.patch(
                "google.cloud.managed_spark_connect.session._server_spark_version",
                return_value="4.0.2",  # The new session's first RPC worked.
            ),
            mock.patch("time.sleep"),
        ):
            client_instance = client_cls.return_value
            operation = mock.Mock()
            operation.result.return_value = response
            client_instance.create_session.return_value = operation
            terminating = Session()
            terminating.state = Session.State.TERMINATING
            client_instance.get_session.return_value = terminating

            builder = ManagedSparkSession.builder.projectId(
                "test-project"
            ).location("test-region")
            session = builder.getOrCreate()
            try:
                assert creds.valid is True
                assert creds.token == "prewarmed-token"
                assert len(creds.refresh_threads) == 1
                proxy_obj = session.client._channel._proxy
                assert proxy_obj._accept_thread is not None
                assert proxy_obj._accept_thread.is_alive()
            finally:
                session.stop()

            assert not proxy_obj._accept_thread.is_alive()
            gc.collect()

        resource_warnings = [
            str(w.message)
            for w in caught_warnings
            if issubclass(w.category, ResourceWarning)
        ]
        assert resource_warnings == []
    session_mod.clear_dataproc_caches()


def test_proxy_stop_and_channel_close_cleanly_teardown_active_connections(
    monkeypatch,
):
    """ManagedSparkSessionProxy.stop() and ProxiedChannel.close() close all active sockets and threads without ResourceWarnings."""
    for proxy_var in (
        "http_proxy",
        "https_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
    ):
        monkeypatch.delenv(proxy_var, raising=False)

    class Service(base_pb2_grpc.SparkConnectServiceServicer):

        def ExecutePlan(self, request, context):
            for idx in range(3):
                yield proto.ExecutePlanResponse(
                    session_id=request.session_id,
                    operation_id=f"{request.operation_id}-{idx}",
                )

    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    base_pb2_grpc.add_SparkConnectServiceServicer_to_server(
        Service(), grpc_server
    )
    grpc_port = grpc_server.add_insecure_port("127.0.0.1:0")
    grpc_server.start()

    ws_server, ws_port, ws_thread = _start_ws_to_grpc_bridge(grpc_port)
    real_ws_connect = websocketclient.connect

    def local_ws_connect(uri, **kwargs):
        return real_ws_connect(
            uri.replace("wss://", "ws://", 1),
            proxy=None,
            **kwargs,
        )

    creds = _PrewarmTrackingCredentials()
    proxy.clear_credentials_cache()

    try:
        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            with (
                mock.patch.object(
                    proxy.googleauth, "default", return_value=(creds, "proj")
                ),
                mock.patch.object(
                    proxy.websocketclient,
                    "connect",
                    side_effect=local_ws_connect,
                ),
            ):
                proxied_channel = core.ProxiedChannel(
                    f"127.0.0.1:{ws_port}", is_active_callback=lambda: True
                )
                stub = base_pb2_grpc.SparkConnectServiceStub(proxied_channel)
                call = stub.ExecutePlan(
                    proto.ExecutePlanRequest(
                        session_id="s1", operation_id="op-close"
                    )
                )
                # Read one response so the proxy connection and backend websocket are actively open.
                first = next(call)
                assert first.session_id == "s1"

                proxy_obj = proxied_channel._proxy
                assert len(proxy_obj._active_client_sockets) >= 1
                assert len(proxy_obj._active_backend_sockets) >= 1

                # Closing the channel while stream is open must cleanly close
                # frontend, client, and backend sockets and join proxy threads.
                proxied_channel.close()

                assert len(proxy_obj._active_client_sockets) == 0
                assert len(proxy_obj._active_backend_sockets) == 0
                assert (
                    proxy_obj._accept_thread is None
                    or not proxy_obj._accept_thread.is_alive()
                )
                for t in list(proxy_obj._conn_threads):
                    t.join(timeout=5.0)
                    assert not t.is_alive()

                del call
                gc.collect()

            resource_warnings = [
                str(w.message)
                for w in caught_warnings
                if issubclass(w.category, ResourceWarning)
            ]
            assert (
                resource_warnings == []
            ), f"Unexpected ResourceWarnings: {resource_warnings}"
    finally:
        ws_server.shutdown()
        ws_thread.join(timeout=2)
        grpc_server.stop(grace=None)
        proxy.clear_credentials_cache()


def test_session_stop_clears_global_refs_even_when_client_close_raises(caplog):
    """If client.close() raises during stop(), global/thread-local session refs are still cleared."""
    from google.cloud.managed_spark_connect import ManagedSparkSession

    fake_session = object.__new__(ManagedSparkSession)
    fake_session.instrumentation = None
    fake_session._client = mock.MagicMock()
    fake_session._client.close.side_effect = RuntimeError("close boom")
    fake_session._sqm = mock.Mock()

    ManagedSparkSession._default_session = fake_session
    ManagedSparkSession._active_session.session = fake_session
    ManagedSparkSession._active_s8s_session_id = None
    try:
        fake_session.stop(terminate=False)
        assert ManagedSparkSession._default_session is None
        assert (
            getattr(ManagedSparkSession._active_session, "session", None)
            is None
        )
        assert "Failed to close the Spark Connect client" in [
            r.getMessage() for r in caplog.records if r.levelname == "WARNING"
        ]
        fake_session._sqm.close.assert_called_once_with()
        # The failed close still counts: pyspark's __del__ doesn't retry it.
        fake_session.__del__()
        fake_session._client.close.assert_called_once_with()
    finally:
        ManagedSparkSession._default_session = None
        ManagedSparkSession._active_session.session = None


def _attached_session():
    from google.cloud.managed_spark_connect import ManagedSparkSession
    from google.cloud.managed_spark_connect.client import ManagedSparkChannelBuilder

    cb = ManagedSparkChannelBuilder(
        "sc://localhost/;session_id=00000000-0000-0000-0000-000000000000;use_ssl=true"
    )
    return ManagedSparkSession(connection=cb)


def test_session_close_unregisters_atexit_and_allows_gc(monkeypatch):
    """ManagedSparkSession.__init__ sets SPARK_CONNECT_MODE_ENABLED=1 and _close_client/stop unregisters the client's pyspark atexit hook so sessions and channels are GC'd."""
    import weakref

    monkeypatch.delenv("SPARK_CONNECT_MODE_ENABLED", raising=False)

    def make_and_stop():
        s = _attached_session()
        assert os.environ.get("SPARK_CONNECT_MODE_ENABLED") == "1"
        sref = weakref.ref(s)
        cref = weakref.ref(s.client)
        chref = weakref.ref(s.client._channel)
        s._close_client()
        return sref, cref, chref

    sref, cref, chref = make_and_stop()
    gc.collect()
    assert sref() is None
    assert cref() is None
    assert chref() is None


def test_closed_session_is_freed_without_the_cyclic_gc(monkeypatch):
    """_close_client breaks the session <-> client cycles (hooks, wrappers,
    progress handler), so a stopped session is freed by reference counting
    on the thread that drops it, not later by the GC on an arbitrary one."""
    import weakref

    from google.cloud.managed_spark_connect import ManagedSparkSession

    monkeypatch.setattr(ManagedSparkSession, "_active_s8s_session_id", None)
    s = _attached_session()
    s._register_progress_execution_handler()
    s.stop()
    sref = weakref.ref(s)
    gc.disable()
    try:
        del s
        assert sref() is None
    finally:
        gc.enable()


def test_gc_of_stopped_session_on_release_pool_thread_keeps_pool_usable(
    monkeypatch,
):
    """Regression: pyspark's SparkSession.__del__ closed the client again.

    When the GC collected a stopped session on a ReleaseExecute pool worker,
    that close shut the shared release pool down from one of its own
    threads, which fails after marking it shut down but before clearing it,
    so every later ReleaseExecute in the process raised "cannot schedule new
    futures after shutdown".
    """
    import weakref

    from pyspark.sql.connect.client.reattach import (
        ExecutePlanResponseReattachableIterator as ReattachableIterator,
    )

    from google.cloud.managed_spark_connect import ManagedSparkSession

    monkeypatch.setattr(ManagedSparkSession, "_active_s8s_session_id", None)
    s = _attached_session()
    s.stop()
    s._keep_alive_until_gc = s  # Only the cyclic GC can free it now.
    sref = weakref.ref(s)
    del s

    def release_pool():
        """The shared pool, created if needed: by a classmethod up to pyspark
        4.1, by an instance property (of class-level state) from 4.2."""
        get = getattr(
            ReattachableIterator, "_get_or_create_release_thread_pool", None
        )
        if get is not None:
            return get()
        return ReattachableIterator._release_thread_pool.fget(
            ReattachableIterator
        )

    pool = release_pool()
    pool.submit(gc.collect).result(timeout=10)
    assert sref() is None

    assert release_pool() is pool
    pool.submit(lambda: None).result(timeout=10)


def test_stopping_a_non_default_session_leaves_the_default_alone(monkeypatch):
    """Stopping a directly attached session must not terminate the default
    session's server session or clear its class-level state."""
    from google.cloud.managed_spark_connect import ManagedSparkSession
    from google.cloud.managed_spark_connect import session as session_mod

    default = object()
    for name, value in (
        ("_default_session", default),
        ("_active_s8s_session_id", "sc-default"),
        ("_project_id", "p"),
        ("_region", "r"),
    ):
        monkeypatch.setattr(ManagedSparkSession, name, value)
    terminate = mock.Mock()
    monkeypatch.setattr(session_mod, "terminate_s8s_session", terminate)

    attached = _attached_session()
    attached.stop(terminate=True)

    terminate.assert_not_called()
    assert attached.client.is_closed
    assert ManagedSparkSession._default_session is default
    assert ManagedSparkSession._active_s8s_session_id == "sc-default"
    assert ManagedSparkSession._project_id == "p"


def test_close_client_restores_every_hooked_client_method(monkeypatch):
    from google.cloud.managed_spark_connect import ManagedSparkSession

    monkeypatch.setattr(ManagedSparkSession, "_active_s8s_session_id", None)
    s = _attached_session()
    hooked = (
        "_execute_plan_request_with_metadata",
        "_execute",
        "_execute_and_fetch_as_iterator",
        "_execute_and_fetch",
    )
    assert all(name in s.client.__dict__ for name in hooked)

    s.stop()

    assert not [name for name in hooked if name in s.client.__dict__]


def test_stop_terminates_even_if_pyspark_default_is_foreign(
    dataproc_mocks, monkeypatch
):
    """A plain pyspark Connect session created earlier holds pyspark's
    default session; the managed session must still own (and terminate)
    its own server session."""
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    from google.cloud.managed_spark_connect import ManagedSparkSession

    # Without ManagedSparkSession's own _default_session, this one would be
    # inherited, and the managed session would never become the default.
    monkeypatch.setattr(ConnectSession, "_default_session", object())

    session = (
        ManagedSparkSession.builder.projectId("test-project")
        .location("test-region")
        .getOrCreate()
    )
    session.stop()

    dataproc_mocks["client"].terminate_session.assert_called_once()
    assert ManagedSparkSession._active_s8s_session_id is None


def test_get_or_create_ignores_a_foreign_active_pyspark_session(
    dataproc_mocks, monkeypatch
):
    """pyspark's per-thread active session is shared with plain pyspark
    sessions; the managed builder must not mistake one for its own."""
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    from google.cloud.managed_spark_connect import ManagedSparkSession

    foreign = mock.Mock(spec=["is_stopped"], is_stopped=False)
    monkeypatch.setattr(
        ConnectSession._active_session, "session", foreign, raising=False
    )
    assert ConnectSession.getActiveSession() is foreign
    assert ManagedSparkSession.getActiveSession() is None

    client = dataproc_mocks["client"]
    stop_response = client.get_session.return_value
    session = (
        ManagedSparkSession.builder.projectId("test-project")
        .location("test-region")
        .getOrCreate()
    )
    try:
        assert isinstance(session, ManagedSparkSession)
        # A second getOrCreate() reuses the managed session (still ACTIVE),
        # not the foreign one.
        client.get_session.return_value = dataproc_mocks["response"]
        again = (
            ManagedSparkSession.builder.projectId("test-project")
            .location("test-region")
            .getOrCreate()
        )
        assert again is session
    finally:
        client.get_session.return_value = stop_response
        session.stop()
    client.terminate_session.assert_called_once()


def test_get_or_create_reusing_the_active_session_makes_it_the_default(
    dataproc_mocks,
):
    """getOrCreate() reusing the in-process session makes it the default
    again, even if the default was cleared, so that its stop() still
    terminates the server session and clears the class-level state."""
    from google.cloud.managed_spark_connect import ManagedSparkSession

    def builder():
        return ManagedSparkSession.builder.projectId("test-project").location(
            "test-region"
        )

    client = dataproc_mocks["client"]
    stop_response = client.get_session.return_value
    session = builder().getOrCreate()
    try:
        ManagedSparkSession._default_session = None
        client.get_session.return_value = dataproc_mocks["response"]
        again = builder().getOrCreate()
        assert again is session
        assert ManagedSparkSession._default_session is session
    finally:
        client.get_session.return_value = stop_response
        session.stop()
    client.terminate_session.assert_called_once()
    assert ManagedSparkSession._active_s8s_session_id is None


def test_failed_termination_keeps_the_session_so_stop_can_be_retried(
    dataproc_mocks,
):
    """A transient TerminateSession failure must not forget the server
    session: the error names it, and a retried stop() terminates it."""
    from google.api_core.exceptions import ServiceUnavailable

    from google.cloud.managed_spark_connect import ManagedSparkSession
    from google.cloud.managed_spark_connect.exceptions import (
        ManagedSparkConnectException,
    )

    client = dataproc_mocks["client"]
    session = (
        ManagedSparkSession.builder.projectId("test-project")
        .location("test-region")
        .getOrCreate()
    )
    session_id = ManagedSparkSession._active_s8s_session_id
    assert session_id
    client.terminate_session.side_effect = [ServiceUnavailable("blip"), None]

    with pytest.raises(ManagedSparkConnectException) as excinfo:
        session.stop()

    assert session_id in str(excinfo.value)
    assert "blip" in str(excinfo.value)
    assert ManagedSparkSession._active_s8s_session_id == session_id
    assert ManagedSparkSession._default_session is session
    assert not session.__dict__.get("_client_closed")

    session.stop()

    assert client.terminate_session.call_count == 2
    assert ManagedSparkSession._active_s8s_session_id is None
    assert ManagedSparkSession._default_session is None
    assert session.__dict__.get("_client_closed")
